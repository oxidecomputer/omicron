// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::deployment::SledFilter;
use crate::external_api::sled::SledPolicy;
use crate::external_api::sled::SledState;
use chrono::DateTime;
use chrono::Utc;
use omicron_common::api::external::Error;
use omicron_generation_kinds::SledExpungeRequestGeneration;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledUuid;
use sled_agent_types::inventory::SledRole;
use sled_hardware_types::BaseboardId;
use std::fmt;
use trust_quorum_types::membership::TRUST_QUORUM_MIN_MEMBERS;
use trust_quorum_types::types::Epoch;

/// Cubby numbers which indicate the sled is a scrimlet.
///
/// These match the `local_sled` values in `smf/mgs/config.toml`.
///
/// Note that sp-sim racks are set up differently: for them, the respective MGS
/// configs specify that the the two scrimlets are in cubbies 0 and 1
/// respectively. So in those racks, this list doesn't identify the scrimlets,
/// and expunge creation checks rely on the sled row's role instead.
///
/// TODO: This is dubious in a couple of ways:
///
/// 1. The sled row should surely be authoritative here. But we have to do this
///    additional check because a switch hardware failure can cause the sled role
///    to flap between Scrimlet and Gimlet. That seems wrong to me?
/// 2. Why do simulated racks use a different numbering scheme? We should resolve
///    this.
pub const SWITCH_ATTACHED_SLED_CUBBIES: [u16; 2] = [14, 16];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(strum::VariantArray))]
pub enum SledExpungeRequestFinishedState {
    Done,
    Aborted,
    InvariantViolation,
}

impl SledExpungeRequestFinishedState {
    pub fn kind(&self) -> SledExpungeRequestStateKind {
        match self {
            Self::Done => SledExpungeRequestStateKind::Done,
            Self::Aborted => SledExpungeRequestStateKind::Aborted,
            Self::InvariantViolation => {
                SledExpungeRequestStateKind::InvariantViolation
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FinishedSledExpungeRequest {
    pub id: SledExpungeRequestUuid,
    pub state: SledExpungeRequestFinishedState,
}

/// A reason that sled expunge request creation was refused.
///
/// The mapping of enum variants to HTTP status codes and messages is done in
/// [`Self::into_error`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(strum::EnumDiscriminants))]
#[cfg_attr(
    test,
    strum_discriminants(
        name(SledExpungeRefusalKind),
        derive(strum::VariantArray)
    )
)]
#[must_use]
pub enum SledExpungeRefusal {
    BaseboardHasUnfinishedRequest {
        sled_id: SledUuid,
        baseboard_id: BaseboardId,
        request_id: SledExpungeRequestUuid,
        request_sled_id: SledUuid,
        request_state: SledExpungeRequestStateKind,
    },
    NotExpungeable {
        sled_id: SledUuid,
        policy: SledPolicy,
        state: SledState,
        latest_finished_request: Option<FinishedSledExpungeRequest>,
    },
    SerialMismatch {
        sled_id: SledUuid,
        acknowledged_serial: String,
    },
    Scrimlet {
        sled_id: SledUuid,
        reason: SledExpungeScrimletReason,
    },
    NotTrustQuorumMember {
        sled_id: SledUuid,
        baseboard_id: BaseboardId,
        rack_id: RackUuid,
        epoch: Epoch,
    },
    TooFewTrustQuorumMembers {
        sled_id: SledUuid,
        rack_id: RackUuid,
        num_members: usize,
    },
    Raced {
        sled_id: SledUuid,
    },
}

impl SledExpungeRefusal {
    pub fn into_error(self) -> Error {
        match self {
            Self::BaseboardHasUnfinishedRequest {
                sled_id,
                baseboard_id,
                request_id,
                request_sled_id,
                request_state,
            } => Error::conflict(format!(
                "Cannot expunge sled {sled_id}: its baseboard {} already has \
                 an unfinished expunge request, {}, for sled {} (state {}). \
                 Wait for that request to finish, then retry. Use \
                 sled_expunge_request_view to follow its progress; its \
                 last_error says what, if anything, needs attention. If it is \
                 not making progress, contact Oxide support.",
                baseboard_id, request_id, request_sled_id, request_state,
            )),
            Self::NotExpungeable {
                sled_id,
                policy,
                state,
                latest_finished_request,
            } => {
                let finished = match latest_finished_request {
                    None => String::new(),
                    Some(FinishedSledExpungeRequest {
                        id,
                        state: SledExpungeRequestFinishedState::Done,
                    }) => format!(
                        " The sled's most recent expunge request, {id}, is \
                         done; use sled_expunge_request_view to see its \
                         details."
                    ),
                    Some(FinishedSledExpungeRequest {
                        id,
                        state: SledExpungeRequestFinishedState::Aborted,
                    }) => format!(
                        " The sled's most recent expunge request, {id}, is \
                         aborted; use sled_expunge_request_view to see its \
                         details."
                    ),
                    // Operators see the invariant violation state as "failed".
                    Some(FinishedSledExpungeRequest {
                        id,
                        state:
                            SledExpungeRequestFinishedState::InvariantViolation,
                    }) => format!(
                        " The sled's most recent expunge request, {id}, \
                         failed; contact Oxide support."
                    ),
                };
                match policy {
                    SledPolicy::Expunged => Error::conflict(format!(
                        "Cannot expunge sled {sled_id}: it is already expunged \
                         (its state is {state}).{finished}"
                    )),
                    SledPolicy::InService { .. } => Error::conflict(format!(
                        "Cannot expunge sled {sled_id}: its policy is {policy} \
                         and its state is {state}, but only a sled that is in \
                         service and active can be expunged.{finished}"
                    )),
                }
            }
            Self::SerialMismatch { sled_id, acknowledged_serial } => {
                Error::invalid_request(format!(
                    "Cannot expunge sled {sled_id}: the serial number given to \
                     confirm the request ({acknowledged_serial:?}) does not \
                     match the sled's serial number. Check that this is the \
                     sled you mean to expunge (its serial number is in the \
                     sled's baseboard details, e.g. oxide system hardware sled \
                     view), then retry with that serial number."
                ))
            }
            Self::Scrimlet { sled_id, reason } => Error::conflict(format!(
                "Cannot expunge sled {sled_id}: it is a scrimlet (it manages a \
                 switch), since {reason}. Expunging a scrimlet through this \
                 API is not supported. Contact Oxide support."
            )),
            Self::NotTrustQuorumMember {
                sled_id,
                baseboard_id: sled,
                rack_id,
                epoch,
            } => Error::invalid_request(format!(
                "Cannot expunge sled {sled_id}: its baseboard {sled} is not a \
                 member of the last committed trust quorum configuration for \
                 rack {rack_id} (epoch {epoch}). This API only expunges sleds \
                 that are trust quorum members. If this sled has already left \
                 the trust quorum, contact Oxide support to expunge it.",
            )),
            Self::TooFewTrustQuorumMembers {
                sled_id,
                rack_id,
                num_members,
            } => Error::conflict(format!(
                "Cannot expunge sled {sled_id}: the trust quorum for rack \
                 {rack_id} has {num_members} sleds and must keep at least \
                 {TRUST_QUORUM_MIN_MEMBERS}, so this sled can't be removed \
                 from it. Contact Oxide support."
            )),
            Self::Raced { sled_id } => Error::conflict(format!(
                "Cannot expunge sled {sled_id}: a concurrent trust quorum \
                 reconfiguration or sled expunge request conflicted with this \
                 one. Retry the request; if this persists, contact Oxide \
                 support."
            )),
        }
    }
}

/// Why [`check_sled_expunge_not_scrimlet`] determined that a sled
/// is a scrimlet.
///
/// The variants are in the same order as the rules on that function.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(strum::EnumDiscriminants))]
#[cfg_attr(
    test,
    strum_discriminants(
        name(SledExpungeScrimletReasonKind),
        derive(strum::VariantArray)
    )
)]
pub enum SledExpungeScrimletReason {
    Cubby { slot: u16 },
    SledRow,
}

impl fmt::Display for SledExpungeScrimletReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cubby { slot } => {
                write!(
                    f,
                    "it is in cubby {slot}, which is attached to a switch",
                )
            }
            Self::SledRow => f.write_str("it is recorded as a scrimlet"),
        }
    }
}

/// The error returned by sled expunge request creation.
#[derive(Clone, Debug, PartialEq)]
pub enum SledExpungeRequestCreateError {
    /// There was a concrete operational reason for the refusal.
    Refused(SledExpungeRefusal),
    /// There was some other error, such as a database error.
    Other(Error),
}

impl SledExpungeRequestCreateError {
    pub fn into_error(self) -> Error {
        match self {
            Self::Refused(refusal) => refusal.into_error(),
            Self::Other(error) => error,
        }
    }
}

/// Checks that the sled is in service and active (whether provisionable or
/// not). Sleds in other states cannot be expunged.
pub fn is_sled_expungeable(policy: SledPolicy, state: SledState) -> bool {
    SledFilter::InService.matches_policy_and_state(policy, state)
}

/// Checks that the operator confirmed the request by repeating
/// the sled's serial number.
///
/// The serial number must match exactly.
pub fn check_sled_expunge_serial_acknowledged(
    sled_id: SledUuid,
    sled_serial: &str,
    acknowledged_serial: &str,
) -> Result<(), SledExpungeRefusal> {
    if sled_serial == acknowledged_serial {
        return Ok(());
    }
    Err(SledExpungeRefusal::SerialMismatch {
        sled_id,
        acknowledged_serial: acknowledged_serial.to_string(),
    })
}

/// Refuses a sled that is a scrimlet, because front-door sled expunge (RFD 747)
/// doesn't yet handle scrimlets.
///
/// - If the sled was found in a switch-attached cubby
///   ([`SWITCH_ATTACHED_SLED_CUBBIES`]), refuse.
/// - If the sled row says that it's a scrimlet, refuse.
///
/// See the doc comment on [`SWITCH_ATTACHED_SLED_CUBBIES`] for more about why
/// we do both checks (and why it's somewhat dubious).
pub fn check_sled_expunge_not_scrimlet(
    sled_id: SledUuid,
    presence: SledExpungeCreationPresence,
    sled_row_role: SledRole,
) -> Result<(), SledExpungeRefusal> {
    let switch_attached_slot = match presence {
        SledExpungeCreationPresence::Present { sp_slot, source: _ } => {
            SWITCH_ATTACHED_SLED_CUBBIES.contains(&sp_slot).then_some(sp_slot)
        }
        SledExpungeCreationPresence::Absent => None,
    };
    let reason = match (switch_attached_slot, sled_row_role) {
        (Some(slot), _) => SledExpungeScrimletReason::Cubby { slot },
        (None, SledRole::Scrimlet) => SledExpungeScrimletReason::SledRow,
        (None, SledRole::Gimlet) => return Ok(()),
    };
    Err(SledExpungeRefusal::Scrimlet { sled_id, reason })
}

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
        self.as_unfinished().is_none()
    }

    pub const fn as_unfinished(
        &self,
    ) -> Option<SledExpungeRequestUnfinishedState> {
        match self {
            Self::WaitingForTrustQuorum => {
                Some(SledExpungeRequestUnfinishedState::WaitingForTrustQuorum)
            }
            Self::PoweringOff => {
                Some(SledExpungeRequestUnfinishedState::PoweringOff)
            }
            Self::Expunging => {
                Some(SledExpungeRequestUnfinishedState::Expunging)
            }
            Self::Done | Self::Aborted | Self::InvariantViolation => None,
        }
    }

    pub fn as_finished(&self) -> Option<SledExpungeRequestFinishedState> {
        match self {
            Self::Done => Some(SledExpungeRequestFinishedState::Done),
            Self::Aborted => Some(SledExpungeRequestFinishedState::Aborted),
            Self::InvariantViolation => {
                Some(SledExpungeRequestFinishedState::InvariantViolation)
            }
            Self::WaitingForTrustQuorum
            | Self::PoweringOff
            | Self::Expunging => None,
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
/// Part of [`SledExpungeCreationPresence::Present`] and
/// [`SledExpungeSpSlotSource::AtCreation`].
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
    /// The sled was found powered on in the cubby, and the cubby's Ignition
    /// power was cut.
    PoweredOff { cubby: SledExpungeRecordedCubby },
    /// The sled was found in the cubby already powered off, in A2, so nothing
    /// was done. (Notably, this sled was _not_ Ignition powered off because in
    /// that case the SP would be unresponsive).
    AlreadyOff { cubby: SledExpungeRecordedCubby },
    /// The sled either wasn't in its recorded cubby, or in any powered sled
    /// cubby, so nothing was done.
    ///
    /// Only Ignition powered-on cubbies can be checked, so the sled
    /// may still be in an unpowered one.
    NotFound { last_known_cubby: Option<SledExpungeRecordedCubby> },
}

impl SledExpungePowerOff {
    pub fn cubby(&self) -> Option<SledExpungeRecordedCubby> {
        match self {
            Self::PoweredOff { cubby } | Self::AlreadyOff { cubby } => {
                Some(*cubby)
            }
            Self::NotFound { last_known_cubby } => *last_known_cubby,
        }
    }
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

#[derive(Copy, Clone, Debug, PartialEq, Eq, strum::VariantArray)]
pub enum SledExpungeRequestUnfinishedState {
    WaitingForTrustQuorum,
    PoweringOff,
    Expunging,
}

impl SledExpungeRequestUnfinishedState {
    pub const ALL: &'static [Self] = <Self as strum::VariantArray>::VARIANTS;

    pub fn kind(&self) -> SledExpungeRequestStateKind {
        match self {
            Self::WaitingForTrustQuorum => {
                SledExpungeRequestStateKind::WaitingForTrustQuorum
            }
            Self::PoweringOff => SledExpungeRequestStateKind::PoweringOff,
            Self::Expunging => SledExpungeRequestStateKind::Expunging,
        }
    }
}

impl fmt::Display for SledExpungeRequestUnfinishedState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind().fmt(f)
    }
}

/// Whether the sled was found during expunge request creation.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeCreationPresence {
    /// The sled was found in a cubby.
    Present {
        /// The SP slot where the sled was found.
        sp_slot: u16,
        /// How the sled was found (inventory or live scan).
        source: SledExpungeCreationSpSlotSource,
    },
    /// The sled was not found in any cubby.
    Absent,
}

impl SledExpungeCreationPresence {
    pub fn recorded_cubby(&self) -> Option<SledExpungeRecordedCubby> {
        match self {
            Self::Present { sp_slot, source } => {
                Some(SledExpungeRecordedCubby {
                    slot: *sp_slot,
                    source: SledExpungeSpSlotSource::AtCreation(*source),
                })
            }
            Self::Absent => None,
        }
    }
}

/// [`SledExpungePowerOff`] without associated data.
///
/// The associated data is supplied by the caller. For more information, see
/// [`SledExpungePowerOff`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungePowerOffOutcome {
    /// The sled was powered off via Ignition.
    PoweredOff,
    /// The sled was already off (in A2).
    AlreadyOff,
    /// The sled was not found.
    NotFound,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeRequestAdvance {
    ToPoweringOff,
    ToExpunging { outcome: SledExpungePowerOffOutcome },
}

impl SledExpungeRequestAdvance {
    pub fn from_state(&self) -> SledExpungeRequestUnfinishedState {
        match self {
            Self::ToPoweringOff => {
                SledExpungeRequestUnfinishedState::WaitingForTrustQuorum
            }
            Self::ToExpunging { .. } => {
                SledExpungeRequestUnfinishedState::PoweringOff
            }
        }
    }
}

/// A change of a sled expunge request's state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeRequestTransition {
    /// Advance to the next state.
    Advance(SledExpungeRequestAdvance),
    /// Complete the request successfully.
    ///
    /// This is only valid if the current state is `expunging`.
    Done,
    /// Abort the request.
    ///
    /// This is only valid if the current state is `waiting_for_trust_quorum`.
    Abort,
    /// Record an invariant violation.
    ///
    /// This is valid from any unfinished state.
    InvariantViolation { reason: String },
}

impl SledExpungeRequestTransition {
    /// Returns true if this transition can be written to a request in `state`.
    pub fn applies_to(&self, state: &SledExpungeRequestState) -> bool {
        let kind = state.kind();
        match self {
            Self::Advance(advance) => kind == advance.from_state().kind(),
            Self::Done => kind == SledExpungeRequestStateKind::Expunging,
            Self::Abort => {
                kind == SledExpungeRequestStateKind::WaitingForTrustQuorum
            }
            Self::InvariantViolation { reason: _ } => !kind.is_finished(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::external_api::sled::SledProvisionPolicy;
    use strum::VariantArray;
    use swrite::SWrite;
    use swrite::swriteln;

    // --- Error message snapshots ---

    const EXAMPLE_SLED_ID: SledUuid =
        SledUuid::from_u128(0x5d1a3c1e_0b6e_4f43_9a3b_1f0d5e6c7a81);
    const EXAMPLE_OTHER_SLED_ID: SledUuid =
        SledUuid::from_u128(0x7e2b4d2f_1c7f_4054_8b4c_2a1e6f7d8b92);
    const EXAMPLE_RACK_ID: RackUuid =
        RackUuid::from_u128(0x9f3c5e30_2d80_4165_9c5d_3b2f7a8e9ca3);
    const EXAMPLE_REQUEST_ID: SledExpungeRequestUuid =
        SledExpungeRequestUuid::from_u128(
            0xb15e7052_4fa2_4387_9e7f_5d4b9cab0ec5,
        );

    fn example_baseboard() -> BaseboardId {
        BaseboardId {
            part_number: "913-0000019".to_string(),
            serial_number: "BRM42220001".to_string(),
        }
    }

    fn checked_examples<K, T, F>(examples: F) -> Vec<T>
    where
        K: VariantArray + Copy + PartialEq + fmt::Debug,
        for<'a> K: From<&'a T>,
        F: Fn(K) -> Vec<T>,
    {
        let mut all = Vec::new();
        for &kind in K::VARIANTS {
            let listed = examples(kind);
            assert!(!listed.is_empty(), "{kind:?} has at least one example");
            for example in listed {
                assert_eq!(
                    K::from(&example),
                    kind,
                    "an example listed under {kind:?} is of that kind",
                );
                all.push(example);
            }
        }
        all
    }

    fn refusal_examples(
        kind: SledExpungeRefusalKind,
    ) -> Vec<SledExpungeRefusal> {
        let sled_id = EXAMPLE_SLED_ID;
        match kind {
            SledExpungeRefusalKind::BaseboardHasUnfinishedRequest => {
                vec![SledExpungeRefusal::BaseboardHasUnfinishedRequest {
                    sled_id,
                    baseboard_id: example_baseboard(),
                    request_id: EXAMPLE_REQUEST_ID,
                    request_sled_id: EXAMPLE_OTHER_SLED_ID,
                    request_state: SledExpungeRequestStateKind::PoweringOff,
                }]
            }
            SledExpungeRefusalKind::NotExpungeable => {
                let not_expungeable = [
                    (
                        SledPolicy::InService {
                            provision_policy:
                                SledProvisionPolicy::NonProvisionable,
                        },
                        SledState::Decommissioned,
                    ),
                    (SledPolicy::Expunged, SledState::Active),
                ];
                let latest_finished = std::iter::once(None).chain(
                    SledExpungeRequestFinishedState::VARIANTS.iter().map(
                        |&state| {
                            Some(FinishedSledExpungeRequest {
                                id: EXAMPLE_REQUEST_ID,
                                state,
                            })
                        },
                    ),
                );
                let latest_finished: Vec<_> = latest_finished.collect();
                not_expungeable
                    .into_iter()
                    .flat_map(|(policy, state)| {
                        latest_finished.iter().map(move |&finished| {
                            SledExpungeRefusal::NotExpungeable {
                                sled_id,
                                policy,
                                state,
                                latest_finished_request: finished,
                            }
                        })
                    })
                    .collect()
            }
            SledExpungeRefusalKind::SerialMismatch => {
                vec![SledExpungeRefusal::SerialMismatch {
                    sled_id,
                    acknowledged_serial: "BRM42220002".to_string(),
                }]
            }
            SledExpungeRefusalKind::Scrimlet => {
                checked_examples::<SledExpungeScrimletReasonKind, _, _>(
                    scrimlet_reason_examples,
                )
                .into_iter()
                .map(|reason| SledExpungeRefusal::Scrimlet { sled_id, reason })
                .collect()
            }
            SledExpungeRefusalKind::NotTrustQuorumMember => {
                vec![SledExpungeRefusal::NotTrustQuorumMember {
                    sled_id,
                    baseboard_id: example_baseboard(),
                    rack_id: EXAMPLE_RACK_ID,
                    epoch: Epoch(4),
                }]
            }
            SledExpungeRefusalKind::TooFewTrustQuorumMembers => {
                vec![SledExpungeRefusal::TooFewTrustQuorumMembers {
                    sled_id,
                    rack_id: EXAMPLE_RACK_ID,
                    num_members: TRUST_QUORUM_MIN_MEMBERS,
                }]
            }
            SledExpungeRefusalKind::Raced => {
                vec![SledExpungeRefusal::Raced { sled_id }]
            }
        }
    }

    fn scrimlet_reason_examples(
        kind: SledExpungeScrimletReasonKind,
    ) -> Vec<SledExpungeScrimletReason> {
        match kind {
            SledExpungeScrimletReasonKind::Cubby => {
                vec![SledExpungeScrimletReason::Cubby { slot: 14 }]
            }
            SledExpungeScrimletReasonKind::SledRow => {
                vec![SledExpungeScrimletReason::SledRow]
            }
        }
    }

    #[test]
    fn test_sled_expunge_error_messages() {
        let mut out = String::new();
        swriteln!(out, "# SledExpungeRefusal");
        for refusal in
            checked_examples::<SledExpungeRefusalKind, _, _>(refusal_examples)
        {
            let http = dropshot::HttpError::from(refusal.clone().into_error());
            swriteln!(out);
            swriteln!(out, "{refusal:?}");
            swriteln!(out, "  status: {}", http.status_code.as_u16());
            swriteln!(out, "  message: {}", http.external_message);
        }

        expectorate::assert_contents(
            "output/sled_expunge_error_messages.txt",
            &out,
        );
    }

    // --- Creation checks ---

    #[test]
    fn test_check_sled_expunge_not_scrimlet() {
        let sled_id = SledUuid::new_v4();
        let present = |sp_slot| SledExpungeCreationPresence::Present {
            sp_slot,
            source: SledExpungeCreationSpSlotSource::Inventory,
        };
        let absent = SledExpungeCreationPresence::Absent;
        let cases = [
            (
                present(14),
                SledRole::Gimlet,
                Some(SledExpungeScrimletReason::Cubby { slot: 14 }),
            ),
            (
                present(16),
                SledRole::Scrimlet,
                Some(SledExpungeScrimletReason::Cubby { slot: 16 }),
            ),
            (present(3), SledRole::Gimlet, None),
            (
                present(3),
                SledRole::Scrimlet,
                Some(SledExpungeScrimletReason::SledRow),
            ),
            (absent, SledRole::Gimlet, None),
            (
                absent,
                SledRole::Scrimlet,
                Some(SledExpungeScrimletReason::SledRow),
            ),
        ];

        for (presence, sled_row_role, reason) in cases {
            let expected = match reason {
                None => Ok(()),
                Some(reason) => {
                    Err(SledExpungeRefusal::Scrimlet { sled_id, reason })
                }
            };
            assert_eq!(
                check_sled_expunge_not_scrimlet(
                    sled_id,
                    presence,
                    sled_row_role,
                ),
                expected,
                "{presence:?}, sled row {sled_row_role:?}",
            );
        }
    }

    // --- State transitions ---

    #[test]
    fn test_sled_expunge_request_transition_applies_to() {
        let now = Utc::now();
        let states = [
            SledExpungeRequestState::WaitingForTrustQuorum {
                cubby: None,
                last_error: None,
            },
            SledExpungeRequestState::PoweringOff {
                cubby: None,
                last_error: None,
            },
            SledExpungeRequestState::Expunging {
                power_off: SledExpungePowerOff::NotFound {
                    last_known_cubby: None,
                },
                last_error: None,
            },
            SledExpungeRequestState::Done {
                power_off: SledExpungePowerOff::NotFound {
                    last_known_cubby: None,
                },
                time_completed: now,
            },
            SledExpungeRequestState::Aborted {
                cubby: None,
                time_completed: now,
            },
            SledExpungeRequestState::InvariantViolation {
                power_off: SledExpungePowerOffProgress::Pending { cubby: None },
                reason: "reason".to_string(),
                time_completed: now,
            },
        ];
        let cases = [
            (
                SledExpungeRequestTransition::Advance(
                    SledExpungeRequestAdvance::ToPoweringOff,
                ),
                vec![SledExpungeRequestStateKind::WaitingForTrustQuorum],
            ),
            (
                SledExpungeRequestTransition::Advance(
                    SledExpungeRequestAdvance::ToExpunging {
                        outcome: SledExpungePowerOffOutcome::NotFound,
                    },
                ),
                vec![SledExpungeRequestStateKind::PoweringOff],
            ),
            (
                SledExpungeRequestTransition::Done,
                vec![SledExpungeRequestStateKind::Expunging],
            ),
            (
                SledExpungeRequestTransition::Abort,
                vec![SledExpungeRequestStateKind::WaitingForTrustQuorum],
            ),
            (
                SledExpungeRequestTransition::InvariantViolation {
                    reason: "reason".to_string(),
                },
                vec![
                    SledExpungeRequestStateKind::WaitingForTrustQuorum,
                    SledExpungeRequestStateKind::PoweringOff,
                    SledExpungeRequestStateKind::Expunging,
                ],
            ),
        ];
        for (transition, legal_from) in cases {
            for state in &states {
                assert_eq!(
                    transition.applies_to(state),
                    legal_from.contains(&state.kind()),
                    "{transition:?} from {}",
                    state.kind(),
                );
            }
        }
    }
}
