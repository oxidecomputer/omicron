// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::deployment::SledFilter;
use crate::external_api::rack::RackMembershipVersion;
use crate::external_api::sled;
use crate::external_api::sled::SledPolicy;
use crate::external_api::sled::SledState;
use crate::internal_api::background::MgsPowerOffSuccess;
use crate::internal_api::background::MgsPowerOffSuccessKind;
use crate::internal_api::background::SledExpungeMgsPowerOffFailure;
use chrono::DateTime;
use chrono::Utc;
use gateway_types::ignition::SpIgnitionSystemType;
use iddqd::IdOrdItem;
use iddqd::IdOrdMap;
use iddqd::id_upcast;
use omicron_common::api::external::Error;
use omicron_generation_kinds::SledExpungeRequestGeneration;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledUuid;
use serde::Deserialize;
use serde::Serialize;
use sled_hardware_types::BaseboardId;
use std::fmt;
use std::net::SocketAddrV6;
use std::num::NonZeroUsize;
use trust_quorum_types::membership::TRUST_QUORUM_MIN_MEMBERS;
use trust_quorum_types::types::Epoch;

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
    TooManyCrucibleResources {
        sled_id: SledUuid,
        num_resources: u64,
        limit: u32,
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
                baseboard_id,
                request_id,
                request_sled_id,
                sled::SledExpungeRequestStateKind::from(request_state),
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
            Self::NotTrustQuorumMember {
                sled_id,
                baseboard_id: sled,
                rack_id,
                epoch,
            } => Error::invalid_request(format!(
                "Cannot expunge sled {sled_id}: its baseboard {sled} is not a \
                 member of the current rack membership for rack {rack_id} \
                 (version {epoch}). This API only expunges sleds that are rack \
                 members. If this sled has already left the rack membership, \
                 contact Oxide support to expunge it.",
            )),
            Self::TooFewTrustQuorumMembers {
                sled_id,
                rack_id,
                num_members,
            } => Error::conflict(format!(
                "Cannot expunge sled {sled_id}: the rack membership for rack \
                 {rack_id} has {num_members} sleds and must keep at least \
                 {TRUST_QUORUM_MIN_MEMBERS}, so this sled can't be removed \
                 from it. Contact Oxide support."
            )),
            Self::TooManyCrucibleResources {
                sled_id,
                num_resources,
                limit,
            } => Error::conflict(format!(
                "Cannot expunge sled {sled_id}: its in-service physical disks \
                 hold {num_resources} storage regions and region snapshots, \
                 which exceeds the limit of {limit}. Contact Oxide support."
            )),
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

/// Why one MGS failed to power off the sled in a cubby.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MgsPowerOffFailure {
    /// The baseboard could not be identified.
    Unidentified { reason: CubbyUnidentifiedReason },
    /// A different baseboard was present in the cubby.
    OtherBaseboardPresent { found: BaseboardId },
    /// Sending the power-off request to Ignition failed.
    ///
    /// This doesn't necessarily mean the sled is still on -- it could just be
    /// that the reply was lost.
    IgnitionPowerOffFailed { reason: IgnitionCommandFailure },
}

impl MgsPowerOffFailure {
    /// Returns `true` if we successfully determined that the target baseboard
    /// is in the cubby.
    pub fn verified_target_baseboard(&self) -> bool {
        match self {
            // This means that we verified that the cubby is in the baseboard,
            // then the Ignition request failed.
            Self::IgnitionPowerOffFailed { reason: _ } => true,
            Self::Unidentified { reason: _ }
            | Self::OtherBaseboardPresent { found: _ } => false,
        }
    }
}

impl fmt::Display for MgsPowerOffFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unidentified { reason } => {
                write!(f, "could not identify the baseboard: {reason}")
            }
            Self::OtherBaseboardPresent { found } => {
                write!(
                    f,
                    "another sled ({found}) was in this cubby, so did not \
                     power it off"
                )
            }
            Self::IgnitionPowerOffFailed { reason } => {
                write!(f, "ignition power-off failed: {reason}")
            }
        }
    }
}

/// Why the baseboard in a sled cubby could not be identified.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CubbyUnidentifiedReason {
    /// MGS indicated that it couldn't reach the SP.
    SpUnreachable { error: String },
    /// Some other failure occurred, such as MGS being unreachable.
    MgsRequestFailed { error: String },
}

impl fmt::Display for CubbyUnidentifiedReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SpUnreachable { error } => {
                write!(f, "SP unreachable: {error}")
            }
            Self::MgsRequestFailed { error } => {
                write!(f, "MGS request failed: {error}")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SledExpungeMgsReadFailure {
    pub mgs: SocketAddrV6,
    pub reason: CubbyUnidentifiedReason,
}

impl IdOrdItem for SledExpungeMgsReadFailure {
    type Key<'a> = SocketAddrV6;

    fn key(&self) -> Self::Key<'_> {
        self.mgs
    }

    id_upcast!();
}

/// Why an Ignition request through MGS failed.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IgnitionCommandFailure {
    /// MGS indicated that its request to its switch's SP failed.
    SwitchSpRequestFailed { error: String },
    /// Some other failure occurred, such as MGS being unreachable.
    MgsRequestFailed { error: String },
}

impl fmt::Display for IgnitionCommandFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SwitchSpRequestFailed { error } => {
                write!(f, "request to the switch's SP failed: {error}")
            }
            Self::MgsRequestFailed { error } => {
                write!(f, "MGS request failed: {error}")
            }
        }
    }
}

/// How an attempt to power off the sled in one cubby, trying
/// each of the rack's MGSes in turn, ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PowerOffAtSlotOutcome {
    /// The sled was powered off successfully.
    PoweredDown(MgsPowerOffSuccess),
    /// We could not confirm that the sled was powered off.
    ///
    /// In most cases it means that the sled could not be powered off, but it's
    /// possible that the power-off occurred anyway and we failed to receive a
    /// confirmation.
    NotPoweredOff {
        /// What happened when we tried to reach out to each MGS.
        failed_attempts: IdOrdMap<SledExpungeMgsPowerOffFailure>,
    },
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

impl From<SledExpungeRequest> for sled::SledExpungeRequest {
    fn from(request: SledExpungeRequest) -> Self {
        let SledExpungeRequest {
            id,
            rack_id,
            sled_id,
            hw_baseboard_id: _,
            baseboard_id,
            tq_epoch,
            state,
            time_created,
            time_modified,
            time_state_updated,
            generation: _,
        } = request;
        Self {
            id,
            rack_id,
            sled_id,
            baseboard_id,
            status: state.into_view(time_state_updated),
            rack_membership_version: RackMembershipVersion(tq_epoch.0),
            time_created,
            time_modified,
            time_state_updated,
        }
    }
}

/// The state of a sled expunge request.
///
/// In the unfinished states (which are ordered by progression), `last_error`
/// describes a problem that the background task is retrying, if there is one.
/// It is cleared when the request moves to its next state.
///
/// `last_error` and the `reason` of `InvariantViolation` are shown to operators
/// as is, so they must not contain raw MGS or SQL errors.
#[derive(Clone, Debug, PartialEq, Eq, strum::EnumDiscriminants)]
#[strum_discriminants(name(SledExpungeRequestStateKind))]
#[strum_discriminants(derive(
    Deserialize,
    Serialize,
    strum::VariantArray,
    strum::IntoStaticStr,
))]
#[strum_discriminants(serde(rename_all = "snake_case"))]
#[strum_discriminants(strum(serialize_all = "snake_case"))]
#[strum_discriminants(doc = "The state of a sled expunge request without the \
                             data. This is what the `state` column stores.")]
pub enum SledExpungeRequestState {
    /// We're waiting for trust quorum to move past `Preparing`.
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
    Done { power_off: SledExpungePowerOff },
    /// The request was aborted.
    ///
    /// Currently, this can only occur due to a trust quorum reconfiguration
    /// being cancelled at the Preparing state. Once trust quorum has moved past
    /// that state, sled expungement is irrevocable.
    Aborted {
        cubby: Option<SledExpungeRecordedCubby>,
        kind: SledExpungeAbortKind,
        /// The trust quorum configuration's free-form abort reason.
        ///
        /// This is only visible through omdb.
        reason: String,
    },
    /// An invariant was broken while the request was being carried out.
    ///
    /// This can only occur due to:
    ///
    /// * A programming error in Nexus.
    /// * Poking at state with omdb.
    /// * The sled being expunged outside the request.
    ///
    /// Sled expungement does not have a "failed" state representing
    /// operational errors; instead, the background task retries requests
    /// forever.
    InvariantViolation {
        power_off: SledExpungePowerOffProgress,
        reason: String,
    },
}

impl SledExpungeRequestState {
    pub fn kind(&self) -> SledExpungeRequestStateKind {
        self.into()
    }

    pub fn recorded_cubby(&self) -> Option<SledExpungeRecordedCubby> {
        match self {
            Self::WaitingForTrustQuorum { cubby, last_error: _ }
            | Self::PoweringOff { cubby, last_error: _ }
            | Self::Aborted { cubby, kind: _, reason: _ } => *cubby,
            Self::Expunging { power_off, last_error: _ }
            | Self::Done { power_off } => power_off.cubby(),
            Self::InvariantViolation { power_off, reason: _ } => {
                power_off.cubby()
            }
        }
    }

    pub fn last_error(&self) -> Option<&str> {
        match self {
            Self::WaitingForTrustQuorum { cubby: _, last_error }
            | Self::PoweringOff { cubby: _, last_error }
            | Self::Expunging { power_off: _, last_error } => {
                last_error.as_deref()
            }
            Self::Done { power_off: _ }
            | Self::Aborted { cubby: _, kind: _, reason: _ }
            | Self::InvariantViolation { power_off: _, reason: _ } => None,
        }
    }

    pub fn settled_power_off(&self) -> Option<SledExpungePowerOff> {
        match self {
            Self::WaitingForTrustQuorum { cubby: _, last_error: _ }
            | Self::PoweringOff { cubby: _, last_error: _ }
            | Self::Aborted { cubby: _, kind: _, reason: _ }
            | Self::InvariantViolation {
                power_off: SledExpungePowerOffProgress::Pending { cubby: _ },
                reason: _,
            } => None,
            Self::Expunging { power_off, last_error: _ }
            | Self::Done { power_off }
            | Self::InvariantViolation {
                power_off: SledExpungePowerOffProgress::Settled(power_off),
                reason: _,
            } => Some(*power_off),
        }
    }

    /// Converts this state to its external view.
    pub fn into_view(
        self,
        time_state_updated: DateTime<Utc>,
    ) -> sled::SledExpungeRequestState {
        match self {
            Self::WaitingForTrustQuorum { cubby, last_error } => {
                sled::SledExpungeRequestState::WaitingForRackMembershipChange {
                    cubby: cubby.map(sled::SledExpungeCubby::from),
                    last_error,
                }
            }
            Self::PoweringOff { cubby, last_error } => {
                sled::SledExpungeRequestState::PoweringOff {
                    cubby: cubby.map(sled::SledExpungeCubby::from),
                    last_error,
                }
            }
            Self::Expunging { power_off, last_error } => {
                sled::SledExpungeRequestState::Expunging {
                    power_off: power_off.into(),
                    last_error,
                }
            }
            Self::Done { power_off } => sled::SledExpungeRequestState::Done {
                power_off: power_off.into(),
                time_completed: time_state_updated,
            },
            Self::Aborted { cubby, kind, reason: _ } => {
                sled::SledExpungeRequestState::Aborted {
                    cubby: cubby.map(sled::SledExpungeCubby::from),
                    abort_reason: kind.into(),
                    time_completed: time_state_updated,
                }
            }
            Self::InvariantViolation { power_off, reason } => {
                sled::SledExpungeRequestState::Failed {
                    failure_reason: reason,
                    power_off: power_off.into(),
                    time_completed: time_state_updated,
                }
            }
        }
    }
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

impl From<SledExpungeRequestStateKind> for sled::SledExpungeRequestStateKind {
    fn from(kind: SledExpungeRequestStateKind) -> Self {
        match kind {
            SledExpungeRequestStateKind::WaitingForTrustQuorum => {
                Self::WaitingForRackMembershipChange
            }
            SledExpungeRequestStateKind::PoweringOff => Self::PoweringOff,
            SledExpungeRequestStateKind::Expunging => Self::Expunging,
            SledExpungeRequestStateKind::Done => Self::Done,
            SledExpungeRequestStateKind::Aborted => Self::Aborted,
            SledExpungeRequestStateKind::InvariantViolation => Self::Failed,
        }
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
/// This is recorded at expunge request creation, from inventory, if the sled
/// is present there.
///
/// This can also be populated or updated during the powering-off step, if a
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

impl From<SledExpungeRecordedCubby> for sled::SledExpungeCubby {
    fn from(cubby: SledExpungeRecordedCubby) -> Self {
        let SledExpungeRecordedCubby { slot, source } = cubby;
        Self { slot, source: source.into() }
    }
}

/// The time at which we learned which cubby a request's sled is in.
///
/// Only the most recent source is kept. For example, if a sled is found in a
/// different cubby after it was found in inventory, the source becomes
/// `Relocated`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SledExpungeSpSlotSource {
    /// The sled's cubby was found at expunge request creation.
    AtCreation(SledExpungeCreationSpSlotSource),
    /// At creation, the sled wasn't in the latest inventory collection. It was
    /// found during the powering-off step.
    FoundAfterAbsent,
    /// The powering-off step found the sled in a different cubby from the one
    /// recorded before.
    Relocated,
}

/// How a sled's cubby was found at expunge request creation.
///
/// Part of [`SledExpungeCreationPresence::Present`] and
/// [`SledExpungeSpSlotSource::AtCreation`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SledExpungeCreationSpSlotSource {
    /// The sled was in the latest inventory collection.
    Inventory,
}

impl fmt::Display for SledExpungeSpSlotSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AtCreation(SledExpungeCreationSpSlotSource::Inventory) => {
                "inventory"
            }
            Self::FoundAfterAbsent => "found_after_absent",
            Self::Relocated => "relocated",
        })
    }
}

impl From<SledExpungeSpSlotSource> for sled::SledExpungeCubbySource {
    fn from(source: SledExpungeSpSlotSource) -> Self {
        match source {
            SledExpungeSpSlotSource::AtCreation(
                SledExpungeCreationSpSlotSource::Inventory,
            ) => Self::Inventory,
            SledExpungeSpSlotSource::FoundAfterAbsent => Self::FoundAfterAbsent,
            SledExpungeSpSlotSource::Relocated => Self::Relocated,
        }
    }
}

/// How the powering-off step settled.
#[derive(Copy, Clone, Debug, PartialEq, Eq, strum::EnumDiscriminants)]
#[strum_discriminants(name(SledExpungePowerOffOutcome))]
#[strum_discriminants(derive(strum::VariantArray, strum::IntoStaticStr))]
#[strum_discriminants(strum(serialize_all = "snake_case"))]
#[strum_discriminants(doc = "[`SledExpungePowerOff`] without associated data.")]
pub enum SledExpungePowerOff {
    /// The sled was found powered on in the cubby, and was powered off
    /// through Ignition.
    PoweredOff { cubby: SledExpungeRecordedCubby },
    /// The sled was found in the cubby already powered off, in A2, so nothing
    /// was done. (Notably, this sled was _not_ Ignition powered off because in
    /// that case the SP would be unresponsive).
    AlreadyOff { cubby: SledExpungeRecordedCubby },
    /// The sled either had no recorded cubby or wasn't in it, and wasn't in any
    /// sled cubby where Ignition indicated the sled was powered on, so the
    /// expunge request proceeded without powering off any sleds.
    ///
    /// Only sleds that are powered on by Ignition can be checked, so the sled
    /// may still be in a cubby, powered off.
    NotFound { last_known_cubby: Option<SledExpungeRecordedCubby> },
}

impl SledExpungePowerOff {
    /// Constructs a new instance of `SledExpungePowerOff` for a successful
    /// power-off.
    pub fn for_success(
        kind: MgsPowerOffSuccessKind,
        cubby: SledExpungeRecordedCubby,
    ) -> Self {
        match kind {
            MgsPowerOffSuccessKind::PoweredOff => Self::PoweredOff { cubby },
            MgsPowerOffSuccessKind::AlreadyOff => Self::AlreadyOff { cubby },
        }
    }

    pub fn cubby(&self) -> Option<SledExpungeRecordedCubby> {
        match self {
            Self::PoweredOff { cubby } | Self::AlreadyOff { cubby } => {
                Some(*cubby)
            }
            Self::NotFound { last_known_cubby } => *last_known_cubby,
        }
    }

    pub fn label(&self) -> &'static str {
        SledExpungePowerOffOutcome::from(self).label()
    }
}

impl From<SledExpungePowerOff> for sled::SledExpungePowerOffOutcome {
    fn from(power_off: SledExpungePowerOff) -> Self {
        match power_off {
            SledExpungePowerOff::PoweredOff { cubby } => {
                Self::PoweredOff { cubby: cubby.into() }
            }
            SledExpungePowerOff::AlreadyOff { cubby } => {
                Self::AlreadyOff { cubby: cubby.into() }
            }
            SledExpungePowerOff::NotFound { last_known_cubby } => {
                Self::NotFound {
                    last_known_cubby: last_known_cubby
                        .map(sled::SledExpungeCubby::from),
                }
            }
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

impl From<SledExpungePowerOffProgress> for sled::SledExpungePowerOffProgress {
    fn from(progress: SledExpungePowerOffProgress) -> Self {
        match progress {
            SledExpungePowerOffProgress::Pending { cubby } => {
                Self::Pending { cubby: cubby.map(sled::SledExpungeCubby::from) }
            }
            SledExpungePowerOffProgress::Settled(power_off) => {
                Self::Settled { outcome: power_off.into() }
            }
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
        /// How the sled was found.
        source: SledExpungeCreationSpSlotSource,
    },
    /// The sled was not in the latest inventory collection.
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

impl SledExpungePowerOffOutcome {
    pub fn label(&self) -> &'static str {
        self.into()
    }
}

/// Who or what aborted the rack membership change corresponding to a sled
/// expungement.
#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Deserialize,
    Serialize,
    strum::VariantArray,
    strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum SledExpungeAbortKind {
    Operator,
    CoordinatorNotInService,
}

impl SledExpungeAbortKind {
    pub fn label(&self) -> &'static str {
        self.into()
    }
}

impl From<SledExpungeAbortKind> for sled::SledExpungeAbortReason {
    fn from(kind: SledExpungeAbortKind) -> Self {
        match kind {
            SledExpungeAbortKind::Operator => Self::Operator,
            SledExpungeAbortKind::CoordinatorNotInService => {
                Self::CoordinatingSledNotInService
            }
        }
    }
}

/// A change of a sled expunge request's state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SledExpungeRequestTransition {
    /// Move to `powering_off`. This is only valid if the
    /// current state is `waiting_for_trust_quorum`.
    ToPoweringOff,
    /// Move to `expunging`, recording how powering the sled off was settled.
    /// This is only valid if the current state is `powering_off`.
    ToExpunging { outcome: SledExpungePowerOffOutcome },
    /// Complete the request successfully.
    ///
    /// This is only valid if the current state is `expunging`.
    Done,
    /// Abort the request.
    ///
    /// This is only valid if the current state is `waiting_for_trust_quorum`.
    Abort { kind: SledExpungeAbortKind, reason: String },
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
            Self::ToPoweringOff => {
                kind == SledExpungeRequestStateKind::WaitingForTrustQuorum
            }
            Self::ToExpunging { outcome: _ } => {
                kind == SledExpungeRequestStateKind::PoweringOff
            }
            Self::Done => kind == SledExpungeRequestStateKind::Expunging,
            Self::Abort { kind: _, reason: _ } => {
                kind == SledExpungeRequestStateKind::WaitingForTrustQuorum
            }
            Self::InvariantViolation { reason: _ } => !kind.is_finished(),
        }
    }

    /// Returns the transition target's state discriminant.
    pub fn target_kind(&self) -> SledExpungeRequestStateKind {
        match self {
            Self::ToPoweringOff => SledExpungeRequestStateKind::PoweringOff,
            Self::ToExpunging { outcome: _ } => {
                SledExpungeRequestStateKind::Expunging
            }
            Self::Done => SledExpungeRequestStateKind::Done,
            Self::Abort { kind: _, reason: _ } => {
                SledExpungeRequestStateKind::Aborted
            }
            Self::InvariantViolation { reason: _ } => {
                SledExpungeRequestStateKind::InvariantViolation
            }
        }
    }
}

/// The baseboard that was read in a sled cubby.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SledCubbyBaseboard {
    pub slot: u16,
    pub baseboard_id: BaseboardId,
    pub prior_failures: IdOrdMap<SledExpungeMgsReadFailure>,
}

impl IdOrdItem for SledCubbyBaseboard {
    type Key<'a> = u16;

    fn key(&self) -> Self::Key<'_> {
        self.slot
    }

    id_upcast!();
}

/// A non-empty set of sled cubbies for which the baseboard could not be
/// identified.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(
    try_from = "IdOrdMap<UnidentifiedCubby>",
    into = "IdOrdMap<UnidentifiedCubby>"
)]
pub struct SledExpungeUnidentifiedCubbies(IdOrdMap<UnidentifiedCubby>);

impl SledExpungeUnidentifiedCubbies {
    pub fn new(
        cubbies: IdOrdMap<UnidentifiedCubby>,
    ) -> Result<Self, NoUnidentifiedCubbiesError> {
        if cubbies.is_empty() {
            Err(NoUnidentifiedCubbiesError)
        } else {
            Ok(Self(cubbies))
        }
    }

    /// Returns the number of cubbies in the set.
    pub fn len(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.0.len())
            .expect("the set is non-empty by construction")
    }

    pub fn iter(&self) -> impl Iterator<Item = &UnidentifiedCubby> {
        self.0.iter()
    }
}

impl TryFrom<IdOrdMap<UnidentifiedCubby>> for SledExpungeUnidentifiedCubbies {
    type Error = NoUnidentifiedCubbiesError;

    fn try_from(
        cubbies: IdOrdMap<UnidentifiedCubby>,
    ) -> Result<Self, Self::Error> {
        Self::new(cubbies)
    }
}

impl From<SledExpungeUnidentifiedCubbies> for IdOrdMap<UnidentifiedCubby> {
    fn from(cubbies: SledExpungeUnidentifiedCubbies) -> Self {
        cubbies.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a list of unidentified sled cubbies must not be empty")]
pub struct NoUnidentifiedCubbiesError;

/// A sled cubby for which the baseboard could not be identified.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct UnidentifiedCubby {
    pub slot: u16,
    /// The reason why the baseboard could not be identified.
    pub reason: RackScanCubbyUnidentifiedReason,
}

impl IdOrdItem for UnidentifiedCubby {
    type Key<'a> = u16;

    fn key(&self) -> Self::Key<'_> {
        self.slot
    }

    id_upcast!();
}

/// Why the baseboard in a sled cubby could not be identified.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RackScanCubbyUnidentifiedReason {
    /// `sp_get` on the cubby failed.
    ReadFailed { failed_attempts: IdOrdMap<SledExpungeMgsReadFailure> },
    /// During a rack-wide scan, the Ignition list for this cubby returned an
    /// unexpected system type.
    ///
    /// This should not happen in practice -- if it does, something has gone
    /// wrong within MGS where it's maybe not mapping Ignition targets to the
    /// correct system types. In any case, the result from MGS cannot be
    /// trusted.
    UnexpectedSystemType { system_type: SpIgnitionSystemType },
}

impl fmt::Display for RackScanCubbyUnidentifiedReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadFailed { failed_attempts } => {
                let mut sep = "";
                for attempt in failed_attempts {
                    write!(f, "{sep}via {}: {}", attempt.mgs, attempt.reason)?;
                    sep = "; ";
                }
                Ok(())
            }
            Self::UnexpectedSystemType { system_type } => {
                f.write_str("ignition reports ")?;
                // Types for which `SpIgnitionSystemType::is_sled` is true
                // aren't reachable here, but we don't want to introduce even
                // more types given the multitude we already have.
                match system_type {
                    SpIgnitionSystemType::Gimlet => f.write_str("a gimlet")?,
                    SpIgnitionSystemType::Cosmo => f.write_str("a cosmo")?,
                    SpIgnitionSystemType::Sidecar => {
                        f.write_str("a sidecar")?
                    }
                    SpIgnitionSystemType::Psc => f.write_str("a PSC")?,
                    SpIgnitionSystemType::Unknown { id } => {
                        write!(f, "a system of unknown type (id {id})")?
                    }
                }
                f.write_str(" in this sled cubby")
            }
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
            SledExpungeRefusalKind::TooManyCrucibleResources => {
                vec![SledExpungeRefusal::TooManyCrucibleResources {
                    sled_id,
                    num_resources: 51,
                    limit: 50,
                }]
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

    // --- State transitions ---

    #[test]
    fn test_sled_expunge_request_transition_applies_to() {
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
            },
            SledExpungeRequestState::Aborted {
                cubby: None,
                kind: SledExpungeAbortKind::Operator,
                reason: "reason".to_string(),
            },
            SledExpungeRequestState::InvariantViolation {
                power_off: SledExpungePowerOffProgress::Pending { cubby: None },
                reason: "reason".to_string(),
            },
        ];
        let cases = [
            (
                SledExpungeRequestTransition::ToPoweringOff,
                vec![SledExpungeRequestStateKind::WaitingForTrustQuorum],
            ),
            (
                SledExpungeRequestTransition::ToExpunging {
                    outcome: SledExpungePowerOffOutcome::NotFound,
                },
                vec![SledExpungeRequestStateKind::PoweringOff],
            ),
            (
                SledExpungeRequestTransition::Done,
                vec![SledExpungeRequestStateKind::Expunging],
            ),
            (
                SledExpungeRequestTransition::Abort {
                    kind: SledExpungeAbortKind::Operator,
                    reason: "reason".to_string(),
                },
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

    // --- Unidentified cubbies ---

    #[test]
    fn test_sled_expunge_unidentified_cubbies_non_empty() {
        assert_eq!(
            SledExpungeUnidentifiedCubbies::new(IdOrdMap::new()),
            Err(NoUnidentifiedCubbiesError),
        );
        let error = serde_json::from_str::<SledExpungeUnidentifiedCubbies>(
            "[]",
        )
        .expect_err(
            "an empty list of unidentified cubbies does not deserialize",
        );
        assert_eq!(
            error.to_string(),
            "a list of unidentified sled cubbies must not be empty",
        );
    }

    // --- External views ---

    /// Tests the external views of the `aborted` and `failed` states.
    #[test]
    fn test_sled_expunge_finished_state_views() {
        const ABORT_REASON: &str = "the abort reason";
        const FAILURE_REASON: &str = "the reason";
        let time_completed: DateTime<Utc> = "2026-11-25T01:02:03Z"
            .parse()
            .expect("parsed the completion timestamp");
        let cubby = SledExpungeRecordedCubby {
            slot: 14,
            source: SledExpungeSpSlotSource::AtCreation(
                SledExpungeCreationSpSlotSource::Inventory,
            ),
        };
        let cubby_view = sled::SledExpungeCubby {
            slot: 14,
            source: sled::SledExpungeCubbySource::Inventory,
        };
        let cases = [
            (
                SledExpungeRequestState::Aborted {
                    cubby: Some(cubby),
                    kind: SledExpungeAbortKind::Operator,
                    reason: ABORT_REASON.to_string(),
                },
                sled::SledExpungeRequestState::Aborted {
                    cubby: Some(cubby_view),
                    abort_reason: sled::SledExpungeAbortReason::Operator,
                    time_completed,
                },
            ),
            (
                SledExpungeRequestState::Aborted {
                    cubby: None,
                    kind: SledExpungeAbortKind::CoordinatorNotInService,
                    reason: ABORT_REASON.to_string(),
                },
                sled::SledExpungeRequestState::Aborted {
                    cubby: None,
                    abort_reason:
                        sled::SledExpungeAbortReason::CoordinatingSledNotInService,
                    time_completed,
                },
            ),
            (
                SledExpungeRequestState::InvariantViolation {
                    power_off: SledExpungePowerOffProgress::Pending {
                        cubby: Some(cubby),
                    },
                    reason: FAILURE_REASON.to_string(),
                },
                sled::SledExpungeRequestState::Failed {
                    failure_reason: FAILURE_REASON.to_string(),
                    power_off: sled::SledExpungePowerOffProgress::Pending {
                        cubby: Some(cubby_view),
                    },
                    time_completed,
                },
            ),
            (
                SledExpungeRequestState::InvariantViolation {
                    power_off: SledExpungePowerOffProgress::Settled(
                        SledExpungePowerOff::PoweredOff { cubby },
                    ),
                    reason: FAILURE_REASON.to_string(),
                },
                sled::SledExpungeRequestState::Failed {
                    failure_reason: FAILURE_REASON.to_string(),
                    power_off: sled::SledExpungePowerOffProgress::Settled {
                        outcome: sled::SledExpungePowerOffOutcome::PoweredOff {
                            cubby: cubby_view,
                        },
                    },
                    time_completed,
                },
            ),
        ];
        for (state, expected) in cases {
            assert_eq!(
                state.clone().into_view(time_completed),
                expected,
                "{state:?}",
            );
        }
    }
}
