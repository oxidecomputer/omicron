// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::v2026_01_21_00::rack::RackMembershipVersion;
use chrono::{DateTime, Utc};
use omicron_uuid_kinds::{RackUuid, SledExpungeRequestUuid, SledUuid};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sled_hardware_types::BaseboardId;
use strum::EnumDiscriminants;

/// Parameters for expunging a sled
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct SledExpungeParams {
    /// Serial number of the sled to expunge
    ///
    /// This must exactly match the serial number of the sled in the path. It
    /// confirms that the caller means to expunge that sled.
    pub serial: String,
    /// Optional overrides for limits on this operation
    ///
    /// Overriding limits is dangerous and should only be done at the direction
    /// of Oxide support.
    #[serde(default)]
    pub override_limits: SledExpungeLimitOverrides,
}

/// Default limit on how many Crucible regions and region snapshots may exist on
/// the in-service physical disks of a sled that's being expunged via the
/// external API
///
/// If the total number exceeds this limit, the expunge request will be refused.
/// See `Nexus::sled_expunge_check_limits()` for details.
///
/// The chosen value here is not very precise.  It's chosen to be large enough
/// to support certain desired customer use cases while still giving us
/// confidence that we won't overload the database.
pub const DEFAULT_MAX_CRUCIBLE_RESOURCES: u32 = 50;

/// Overrides for limits on expunging a sled
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct SledExpungeLimitOverrides {
    /// Maximum number of distributed storage regions and region snapshots that
    /// may be stored on the sled's in-service physical disks and still expunge
    /// that sled via the external API
    ///
    /// Overriding this limit can result in allowing expunge operations that
    /// overload the control plane, requiring Oxide support over the technician
    /// port to restore service. This override is provided for working around
    /// problems at the direction of Oxide support. It should not generally be
    /// used.
    #[serde(default = "default_max_crucible_resources")]
    pub max_crucible_resources: u32,
}

impl Default for SledExpungeLimitOverrides {
    fn default() -> Self {
        SledExpungeLimitOverrides {
            max_crucible_resources: default_max_crucible_resources(),
        }
    }
}

fn default_max_crucible_resources() -> u32 {
    DEFAULT_MAX_CRUCIBLE_RESOURCES
}

/// Response to a call to expunge a sled
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct SledExpungeResponse {
    /// The sled's expunge request
    pub request: SledExpungeRequest,
    /// Whether this call created the request or found an existing one
    pub outcome: SledExpungeResponseOutcome,
}

/// Whether a call to expunge a sled created a request or found an existing one
#[derive(
    Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq,
)]
#[serde(rename_all = "snake_case")]
pub enum SledExpungeResponseOutcome {
    /// This call created a new request, and proposed the rack membership change
    /// that removes the sled.
    Created,
    /// The sled already had an unfinished request, which is returned unchanged.
    Existing,
}

/// A request to expunge a sled
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct SledExpungeRequest {
    /// Unique, immutable, system-controlled identifier for the request
    pub id: SledExpungeRequestUuid,
    /// ID of the rack that the sled is in
    pub rack_id: RackUuid,
    /// ID of the sled being expunged
    pub sled_id: SledUuid,
    /// Part number and serial number of the sled being expunged
    pub baseboard_id: BaseboardId,
    /// Current state of the request, with the details specific to that state
    pub status: SledExpungeRequestState,
    /// Version of the rack membership change that removes the sled
    ///
    /// Use this with `rack_membership_status` to check on that change, or with
    /// `rack_membership_abort` to abort it.
    pub rack_membership_version: RackMembershipVersion,
    /// Timestamp when the request was created
    pub time_created: DateTime<Utc>,
    /// Timestamp when the request was last modified
    pub time_modified: DateTime<Utc>,
    /// Timestamp when the request's state last changed, or when the request was
    /// created if its state hasn't changed since
    ///
    /// Use this to see how long the request has been in its current state.
    /// Unlike `time_modified`, this doesn't change when only `last_error` or
    /// the recorded cubby changes. For a finished request, this is the same as
    /// its `time_completed`.
    pub time_state_updated: DateTime<Utc>,
}

/// State of a sled expunge request, with the details specific to that state
///
/// A request starts in `waiting_for_rack_membership_change`, and then moves
/// through `powering_off` and `expunging` to `done`. A request can instead end
/// as `aborted` or `failed`. The `done`, `aborted` and `failed` states are
/// final.
#[derive(
    Clone,
    Debug,
    Serialize,
    Deserialize,
    JsonSchema,
    PartialEq,
    Eq,
    EnumDiscriminants,
)]
#[serde(tag = "state", rename_all = "snake_case")]
#[strum_discriminants(
    name(SledExpungeRequestStateKind),
    derive(strum::Display),
    strum(serialize_all = "snake_case")
)]
pub enum SledExpungeRequestState {
    /// The request is waiting for the rack membership change that removes the
    /// sled to start committing.
    ///
    /// The sled has not been powered off or expunged yet. Aborting the rack
    /// membership change while the request is in this state also aborts the
    /// request.
    WaitingForRackMembershipChange {
        /// Cubby where the sled's service processor was found when the request
        /// was created
        ///
        /// This is absent if the sled was not found at that time.
        cubby: Option<SledExpungeCubby>,
        /// Why the request needs attention, if it does
        ///
        /// This is set when the rack membership change has taken much longer
        /// than expected to start committing. The message says how to abort the
        /// change. The system keeps waiting for the change while this is set.
        /// It is cleared when the request moves to its next state.
        last_error: Option<String>,
    },
    /// The rack membership change that removes the sled has started committing,
    /// and the system is powering the sled off.
    PoweringOff {
        /// Cubby the sled was last known to be in
        ///
        /// This is absent if no cubby is known.
        cubby: Option<SledExpungeCubby>,
        /// Why the request needs attention, if it does
        ///
        /// This is set when the system couldn't power the sled off, or couldn't
        /// confirm where the sled is. The system keeps retrying while this is
        /// set. It is cleared when the request moves to its next state.
        last_error: Option<String>,
    },
    /// The power-off step has finished, and the system is marking the sled and
    /// its physical disks as expunged.
    Expunging {
        /// Result of powering the sled off
        power_off: SledExpungePowerOffOutcome,
        /// Why the request needs attention, if it does
        ///
        /// The system keeps retrying while this is set. It is cleared when the
        /// request moves to its next state.
        last_error: Option<String>,
    },
    /// The sled and its physical disks have been marked as expunged.
    ///
    /// Recovery from the expungement may not have finished yet. When automatic
    /// planning is enabled, the system goes on to remove the control plane
    /// services that were on the sled and to deploy replacements on other
    /// sleds.
    Done {
        /// Result of powering the sled off
        power_off: SledExpungePowerOffOutcome,
        /// Timestamp when the request completed
        time_completed: DateTime<Utc>,
    },
    /// The request was aborted.
    ///
    /// The rack membership change that removes the sled was aborted while the
    /// request was waiting for it. Either an operator aborted it with
    /// `rack_membership_abort`, or the system aborted it automatically because
    /// the sled coordinating the change was no longer in service.
    ///
    /// The sled was not powered off or expunged, and it is still a member of
    /// the rack.
    ///
    /// To retry the expunge, submit a new expunge request.
    Aborted {
        /// Cubby where the sled's service processor was found when the request
        /// was created
        ///
        /// This is absent if the sled was not found at that time.
        cubby: Option<SledExpungeCubby>,
        /// Why the rack membership change that removes the sled was aborted
        abort_reason: SledExpungeAbortReason,
        /// Timestamp when the request moved to `aborted`
        ///
        /// This can be later than when the rack membership change was aborted.
        time_completed: DateTime<Utc>,
    },
    /// The request can't continue, because the system found a problem that it
    /// can't handle on its own.
    ///
    /// This doesn't happen in normal operation. Contact Oxide support.
    ///
    /// A failed request doesn't mean that the sled was left untouched. The sled
    /// may have been powered off, and it may have been expunged outside this
    /// request. `failure_reason` and `power_off` say how far the request got.
    ///
    /// Requests never fail for operational reasons, such as an unreachable
    /// service processor, because the system keeps retrying those.
    Failed {
        /// Why the request failed
        failure_reason: String,
        /// Whether the power-off step finished before the request failed, and
        /// if so, its result
        power_off: SledExpungePowerOffProgress,
        /// Timestamp when the request failed
        time_completed: DateTime<Utc>,
    },
}

/// Why the rack membership change that removes the sled of an aborted expunge
/// request was aborted
#[derive(
    Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq,
)]
#[serde(rename_all = "snake_case")]
pub enum SledExpungeAbortReason {
    /// An operator aborted the rack membership change with
    /// `rack_membership_abort`.
    Operator,
    /// The system aborted the rack membership change because the sled
    /// coordinating it was no longer in service.
    CoordinatingSledNotInService,
}

/// For a failed request, whether the power-off step finished before the request
/// failed
#[derive(
    Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq,
)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SledExpungePowerOffProgress {
    /// The request failed before the power-off step finished.
    ///
    /// The system had not finished powering the sled off, so the sled may still
    /// be running.
    Pending {
        /// Cubby the sled was last known to be in
        ///
        /// This is absent if no cubby is known.
        cubby: Option<SledExpungeCubby>,
    },
    /// The power-off step finished before the request failed.
    //
    // This is a struct variant with an `outcome` field, rather than a newtype
    // variant, so that the outcome is represented as a separate JSON object
    // with its own `type` tag. (A newtype variant would put the outcome's
    // fields, including its `type`, into this object, which would collide with
    // this enum's `type`. Even if we changed one of the tags to be different,
    // the result is still awkward to deal with for clients.)
    Settled {
        /// Result of powering the sled off
        outcome: SledExpungePowerOffOutcome,
    },
}

/// Result of powering off the sled of an expunge request
///
/// The system powers a sled off before it expunges the sled. It first looks in
/// the cubby where the sled was last seen. If the sled isn't there, it checks
/// every sled cubby in the rack that holds a powered-on sled. The system keeps
/// retrying until it has powered the sled off, has found it already powered
/// off, or has identified every powered-on sled in the rack as some other sled.
///
/// Every outcome except `not_found` names the cubby the sled was found in.
/// `not_found` names the cubby the sled was last known to be in, if there is
/// one.
#[derive(
    Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq,
)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SledExpungePowerOffOutcome {
    /// The sled was found powered on in its cubby, and the system powered it
    /// off through Ignition.
    PoweredOff {
        /// The sled's cubby
        cubby: SledExpungeCubby,
    },
    /// The sled was found in its cubby, already powered off, so nothing was
    /// done.
    AlreadyOff {
        /// The sled's cubby
        cubby: SledExpungeCubby,
    },
    /// The sled was not found in its last known cubby, or powered on in any
    /// sled cubby in the rack, so nothing was done.
    ///
    /// Only cubbies that hold a powered-on sled are checked. The sled may have
    /// been removed from the rack, or it may still be sitting in a cubby,
    /// powered off.
    NotFound {
        /// Cubby the sled was last known to be in
        ///
        /// This is absent if the sled was never found.
        last_known_cubby: Option<SledExpungeCubby>,
    },
}

/// Cubby where the sled being expunged was last known to be, and how the
/// system learned that
#[derive(
    Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq,
)]
pub struct SledExpungeCubby {
    /// Physical slot in the rack
    pub slot: u16,
    /// How the system learned that the sled is in this cubby
    pub source: SledExpungeCubbySource,
}

/// How the system learned which cubby the sled of an expunge request is in
///
/// Only the most recent source is kept. For example, if a sled is found in a
/// different cubby after it was found in inventory, the source becomes
/// `relocated`.
#[derive(
    Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq,
)]
#[serde(rename_all = "snake_case")]
pub enum SledExpungeCubbySource {
    /// When the request was created, the sled was found in the latest inventory
    /// collection.
    Inventory,
    /// When the request was created, the sled was not in the latest inventory
    /// collection. It was found later, while it was being powered off.
    FoundAfterAbsent,
    /// While the sled was being powered off, it was found in a different cubby
    /// from the one recorded before.
    Relocated,
}
