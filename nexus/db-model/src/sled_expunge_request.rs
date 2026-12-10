// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::impl_enum_type;
use crate::DbTrustQuorumAbortKind;
use crate::HwBaseboardId;
use crate::SpMgsSlot;
use crate::typed_generation::DbTypedGeneration;
use crate::typed_uuid::DbTypedUuid;
use anyhow::anyhow;
use chrono::DateTime;
use chrono::Utc;
use db_macros::Asset;
use iddqd::IdOrdMap;
use nexus_db_schema::schema::sled_expunge_request;
use nexus_types::sled_expunge::SledExpungeAbortKind;
use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
use nexus_types::sled_expunge::SledExpungePowerOff;
use nexus_types::sled_expunge::SledExpungePowerOffOutcome;
use nexus_types::sled_expunge::SledExpungePowerOffProgress;
use nexus_types::sled_expunge::SledExpungeRecordedCubby;
use nexus_types::sled_expunge::SledExpungeRequestState;
use nexus_types::sled_expunge::SledExpungeRequestStateKind;
use nexus_types::sled_expunge::SledExpungeRequestTransition;
use nexus_types::sled_expunge::SledExpungeSpSlotSource;
use omicron_common::api::external::Error;
use omicron_generation_kinds::SledExpungeRequestGeneration;
use omicron_generation_kinds::SledExpungeRequestGenerationKind;
use omicron_uuid_kinds::DbBaseboardKind;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::RackKind;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledKind;
use omicron_uuid_kinds::SledUuid;
use sled_hardware_types::BaseboardId;
use trust_quorum_types::types::Epoch;

impl_enum_type!(
    SledExpungeRequestStateEnum:

    /// The `sled_expunge_request_state` enum. This mirrors
    /// [`SledExpungeRequestStateKind`].
    #[derive(
        Copy,
        Clone,
        Debug,
        PartialEq,
        Eq,
        AsExpression,
        FromSqlRow,
        strum::VariantArray,
    )]
    pub enum DbSledExpungeRequestState;

    WaitingForTrustQuorum => b"waiting_for_trust_quorum"
    PoweringOff => b"powering_off"
    Expunging => b"expunging"
    Done => b"done"
    Aborted => b"aborted"
    InvariantViolation => b"invariant_violation"
);

impl DbSledExpungeRequestState {
    /// The set of finished states.
    ///
    /// See [`SledExpungeRequestStateKind::is_finished`] for the canonical
    /// definition.
    pub const FINISHED: [Self; 3] = {
        // Yeah... there really isn't a better way to do this if we want the
        // source of truth to be exhaustive matching (in is_finished).
        let all = SledExpungeRequestStateKind::ALL;
        let mut finished = [Self::Done; 3];
        let mut i = 0;
        let mut count = 0;
        while i < all.len() {
            if all[i].is_finished() {
                assert!(
                    count < finished.len(),
                    "FINISHED must have exactly 3 states",
                );
                finished[count] = Self::from_kind(all[i]);
                count += 1;
            }
            i += 1;
        }
        assert!(count == finished.len(), "finished must have exactly 3 states");
        finished
    };

    const fn from_kind(kind: SledExpungeRequestStateKind) -> Self {
        match kind {
            SledExpungeRequestStateKind::WaitingForTrustQuorum => {
                Self::WaitingForTrustQuorum
            }
            SledExpungeRequestStateKind::PoweringOff => Self::PoweringOff,
            SledExpungeRequestStateKind::Expunging => Self::Expunging,
            SledExpungeRequestStateKind::Done => Self::Done,
            SledExpungeRequestStateKind::Aborted => Self::Aborted,
            SledExpungeRequestStateKind::InvariantViolation => {
                Self::InvariantViolation
            }
        }
    }
}

// Forces `FINISHED` to be evaluated when this crate is built.
const _: [DbSledExpungeRequestState; 3] = DbSledExpungeRequestState::FINISHED;

impl From<SledExpungeRequestStateKind> for DbSledExpungeRequestState {
    fn from(kind: SledExpungeRequestStateKind) -> Self {
        Self::from_kind(kind)
    }
}

impl From<DbSledExpungeRequestState> for SledExpungeRequestStateKind {
    fn from(state: DbSledExpungeRequestState) -> Self {
        match state {
            DbSledExpungeRequestState::WaitingForTrustQuorum => {
                Self::WaitingForTrustQuorum
            }
            DbSledExpungeRequestState::PoweringOff => Self::PoweringOff,
            DbSledExpungeRequestState::Expunging => Self::Expunging,
            DbSledExpungeRequestState::Done => Self::Done,
            DbSledExpungeRequestState::Aborted => Self::Aborted,
            DbSledExpungeRequestState::InvariantViolation => {
                Self::InvariantViolation
            }
        }
    }
}

impl_enum_type!(
    SledExpungeSpSlotSourceEnum:

    /// The `sled_expunge_sp_slot_source` enum. This mirrors
    /// [`SledExpungeSpSlotSource`].
    #[derive(
        Copy,
        Clone,
        Debug,
        PartialEq,
        Eq,
        AsExpression,
        FromSqlRow,
        strum::VariantArray,
    )]
    pub enum DbSledExpungeSpSlotSource;

    Inventory => b"inventory"
    FoundAfterAbsent => b"found_after_absent"
    Relocated => b"relocated"
);

impl From<SledExpungeSpSlotSource> for DbSledExpungeSpSlotSource {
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

impl From<DbSledExpungeSpSlotSource> for SledExpungeSpSlotSource {
    fn from(source: DbSledExpungeSpSlotSource) -> Self {
        match source {
            DbSledExpungeSpSlotSource::Inventory => {
                Self::AtCreation(SledExpungeCreationSpSlotSource::Inventory)
            }
            DbSledExpungeSpSlotSource::FoundAfterAbsent => {
                Self::FoundAfterAbsent
            }
            DbSledExpungeSpSlotSource::Relocated => Self::Relocated,
        }
    }
}

impl_enum_type!(
    SledExpungePowerOffOutcomeEnum:

    /// The `sled_expunge_power_off_outcome` enum. See [`SledExpungePowerOff`].
    ///
    /// The cubby is stored in the `sp_slot` and `sp_slot_source` columns.
    #[derive(
        Copy,
        Clone,
        Debug,
        PartialEq,
        Eq,
        AsExpression,
        FromSqlRow,
        strum::VariantArray,
    )]
    pub enum DbSledExpungePowerOffOutcome;

    PoweredOff => b"powered_off"
    AlreadyOff => b"already_off"
    NotFound => b"not_found"
);

impl From<SledExpungePowerOff> for DbSledExpungePowerOffOutcome {
    fn from(power_off: SledExpungePowerOff) -> Self {
        Self::from(SledExpungePowerOffOutcome::from(power_off))
    }
}

impl From<SledExpungePowerOffOutcome> for DbSledExpungePowerOffOutcome {
    fn from(outcome: SledExpungePowerOffOutcome) -> Self {
        match outcome {
            SledExpungePowerOffOutcome::PoweredOff => Self::PoweredOff,
            SledExpungePowerOffOutcome::AlreadyOff => Self::AlreadyOff,
            SledExpungePowerOffOutcome::NotFound => Self::NotFound,
        }
    }
}

impl From<SledExpungeAbortKind> for DbTrustQuorumAbortKind {
    fn from(kind: SledExpungeAbortKind) -> Self {
        match kind {
            SledExpungeAbortKind::Operator => Self::Operator,
            SledExpungeAbortKind::CoordinatorNotInService => {
                Self::CoordinatorNotInService
            }
        }
    }
}

/// The columns changed by an update to a request row other than `time_modified`
/// and `generation`.
///
/// For each field, `None` means the respective column is unchanged. For fields
/// which support it, `Some(None)` means the column is set to NULL.
///
/// See `update_at_generation_read` in nexus-db-queries for where `time_modified`
/// and `generation` are updated.
#[derive(AsChangeset, Clone, Debug, Default, PartialEq, Eq)]
#[diesel(table_name = sled_expunge_request)]
pub struct SledExpungeRequestChanges {
    state: Option<DbSledExpungeRequestState>,
    power_off_outcome: Option<DbSledExpungePowerOffOutcome>,
    stop_reason: Option<Option<String>>,
    abort_kind: Option<Option<DbTrustQuorumAbortKind>>,
    last_error: Option<Option<String>>,
    time_state_updated: Option<DateTime<Utc>>,
    sp_slot: Option<Option<SpMgsSlot>>,
    sp_slot_source: Option<Option<DbSledExpungeSpSlotSource>>,
}

impl SledExpungeRequestChanges {
    /// Creates a new changeset from the provided transition.
    ///
    /// All transitions:
    ///
    /// * Clear `last_error`.
    /// * Set `time_state_updated` to `now` (which is also what `time_modified`
    ///   is set to).
    ///
    /// Writes that aren't transitions, such as recording an error or a cubby,
    /// do not update `time_state_updated`.
    pub fn for_transition(
        transition: SledExpungeRequestTransition,
        now: DateTime<Utc>,
    ) -> Self {
        let state = DbSledExpungeRequestState::from(transition.target_kind());
        let mut power_off_outcome = None;
        let mut stop_reason = None;
        let mut abort_kind = None;
        match transition {
            SledExpungeRequestTransition::ToPoweringOff => {}
            SledExpungeRequestTransition::ToExpunging { outcome } => {
                power_off_outcome =
                    Some(DbSledExpungePowerOffOutcome::from(outcome));
            }
            SledExpungeRequestTransition::Done => {}
            SledExpungeRequestTransition::Abort { kind, reason } => {
                stop_reason = Some(reason);
                abort_kind = Some(DbTrustQuorumAbortKind::from(kind));
            }
            SledExpungeRequestTransition::InvariantViolation { reason } => {
                stop_reason = Some(reason);
            }
        }
        Self {
            state: Some(state),
            power_off_outcome,
            stop_reason: Some(stop_reason),
            abort_kind: Some(abort_kind),
            last_error: Some(None),
            time_state_updated: Some(now),
            sp_slot: None,
            sp_slot_source: None,
        }
    }

    /// Creates a new changeset that only sets `last_error` and otherwise leaves
    /// the state alone.
    pub fn for_last_error(last_error: String) -> Self {
        Self { last_error: Some(Some(last_error)), ..Self::default() }
    }

    /// Creates a new changeset that only sets the recorded cubby and otherwise
    /// leaves the state alone.
    pub fn for_recorded_cubby(cubby: SledExpungeRecordedCubby) -> Self {
        Self {
            sp_slot: Some(Some(SpMgsSlot::from(cubby.slot))),
            sp_slot_source: Some(Some(DbSledExpungeSpSlotSource::from(
                cubby.source,
            ))),
            ..Self::default()
        }
    }

    /// Creates a new changeset that only sets `time_state_updated` and
    /// otherwise leaves the state alone.
    ///
    /// This is only used by tests for backdating timestamps. Production code
    /// should not use it.
    #[cfg(feature = "testing")]
    pub fn for_time_state_updated(time_state_updated: DateTime<Utc>) -> Self {
        Self { time_state_updated: Some(time_state_updated), ..Self::default() }
    }
}

/// A row of the `sled_expunge_request` table.
///
/// Use [`Self::into_sled_expunge_request`] to decode a row into the domain
/// type. Several of these fields are collected together into
/// [`SledExpungeRequestState`], and valid combinations of nullable fields are
/// enforced via CHECK constraints (in the database) and
/// [`Self::into_sled_expunge_request`] (in Rust).
#[derive(Queryable, Insertable, Selectable, Clone, Debug, PartialEq, Asset)]
#[diesel(table_name = sled_expunge_request)]
#[asset(uuid_kind = SledExpungeRequestKind)]
pub struct SledExpungeRequest {
    #[diesel(embed)]
    pub identity: SledExpungeRequestIdentity,
    /// A generation number used for CAS.
    pub generation: DbTypedGeneration<SledExpungeRequestGenerationKind>,
    pub rack_id: DbTypedUuid<RackKind>,
    pub sled_id: DbTypedUuid<SledKind>,
    /// A key into the `hw_baseboard_id` table.
    ///
    /// See [`nexus_types::sled_expunge::SledExpungeRequest::hw_baseboard_id`]
    /// for why the baseboard is recorded.
    pub hw_baseboard_id: DbTypedUuid<DbBaseboardKind>,
    /// The sled's last known cubby.
    ///
    /// Before the power-off step settles, this is the `cubby` field of the
    /// state. After it settles, it is the cubby that `power_off` refers to.
    ///
    /// This is NULL if and only if `sp_slot_source` is NULL. When it's set,
    /// it's between 0 and 31 (`sp_slot_is_sled_cubby`).
    pub sp_slot: Option<SpMgsSlot>,
    /// How we determined the cubby in `sp_slot`.
    ///
    /// See the documentation on [`Self::sp_slot`] for how this is reflected in
    /// [`SledExpungeRequestState`].
    pub sp_slot_source: Option<DbSledExpungeSpSlotSource>,
    /// The version of the rack membership change that removes the sled.
    // TODO this should be a range-checked type similar to Generation/DbGeneration
    pub tq_epoch: i64,
    /// See [`SledExpungeRequestStateKind`] for what each state means.
    pub state: DbSledExpungeRequestState,
    /// The time [`Self::state`] was last updated. For a finished request, this
    /// is the time when it finished.
    pub time_state_updated: DateTime<Utc>,
    /// How the power-off step settled, for states past that point. See
    /// `sp_slot` for the cubby which was powered off.
    pub power_off_outcome: Option<DbSledExpungePowerOffOutcome>,
    /// The `last_error` field for an unfinished request.
    ///
    /// See [`SledExpungeRequestState`] for what this may contain.
    pub last_error: Option<String>,
    /// The `reason` field of [`SledExpungeRequestState::Aborted`] and
    /// [`SledExpungeRequestState::InvariantViolation`].
    pub stop_reason: Option<String>,
    /// The `kind` field of [`SledExpungeRequestState::Aborted`].
    ///
    /// The column's type is shared with trust quorum, and the
    /// `abort_kind_is_known` CHECK constraint rejects `prehistoric` (which only
    /// exists for TQ reconfiguration rows before sled expunge requests were
    /// supported).
    pub abort_kind: Option<DbTrustQuorumAbortKind>,
}

impl SledExpungeRequest {
    pub fn new(
        rack_id: RackUuid,
        sled_id: SledUuid,
        hw_baseboard_id: DbBaseboardUuid,
        cubby: Option<SledExpungeRecordedCubby>,
        tq_epoch: Epoch,
    ) -> anyhow::Result<Self> {
        let tq_epoch = i64::try_from(tq_epoch.0).map_err(|_| {
            anyhow!(
                "trust quorum epoch {tq_epoch} is too large to store in the \
                 database (the largest it can store is {})",
                i64::MAX,
            )
        })?;
        let identity =
            SledExpungeRequestIdentity::new(SledExpungeRequestUuid::new_v4());
        let time_state_updated = identity.time_created;
        Ok(Self {
            identity,
            generation: SledExpungeRequestGeneration::new().into(),
            rack_id: rack_id.into(),
            sled_id: sled_id.into(),
            hw_baseboard_id: hw_baseboard_id.into(),
            sp_slot: cubby.map(|cubby| SpMgsSlot::from(cubby.slot)),
            sp_slot_source: cubby.map(|cubby| cubby.source.into()),
            tq_epoch,
            state: DbSledExpungeRequestState::WaitingForTrustQuorum,
            time_state_updated,
            power_off_outcome: None,
            last_error: None,
            stop_reason: None,
            abort_kind: None,
        })
    }

    /// Decodes this row into the domain type.
    ///
    /// `baseboards` must contain the row's `hw_baseboard_id`. This returns an
    /// error if it doesn't, or if the row breaks one of the invariants that
    /// the CHECK constraints describe.
    pub fn into_sled_expunge_request(
        self,
        baseboards: &IdOrdMap<HwBaseboardId>,
    ) -> Result<nexus_types::sled_expunge::SledExpungeRequest, Error> {
        let Self {
            identity:
                SledExpungeRequestIdentity { id, time_created, time_modified },
            generation,
            rack_id,
            sled_id,
            hw_baseboard_id,
            sp_slot,
            sp_slot_source,
            tq_epoch,
            state,
            time_state_updated,
            power_off_outcome,
            last_error,
            stop_reason,
            abort_kind,
        } = self;
        let id = SledExpungeRequestUuid::from(id);
        let hw_baseboard_id = DbBaseboardUuid::from(hw_baseboard_id);
        let baseboard = baseboards.get(&hw_baseboard_id).ok_or_else(|| {
            Error::internal_error(format!(
                "sled expunge request {id} references hw_baseboard_id \
                 {hw_baseboard_id}, which wasn't loaded"
            ))
        })?;
        let tq_epoch = u64::try_from(tq_epoch).map(Epoch).map_err(|_| {
            Error::internal_error(format!(
                "sled expunge request {id} has tq_epoch {tq_epoch}, which is \
                 negative and so is not a valid trust quorum epoch"
            ))
        })?;
        let columns = SledExpungeRequestStateColumns {
            state,
            sp_slot,
            sp_slot_source,
            power_off_outcome,
            last_error,
            stop_reason,
            abort_kind,
        };
        let state = columns.decode().ok_or_else(|| {
            Error::internal_error(format!(
                "illegal database state (CHECK constraint broken?!): sled \
                 expunge request {id} has {columns:?}"
            ))
        })?;
        Ok(nexus_types::sled_expunge::SledExpungeRequest {
            id,
            rack_id: rack_id.into(),
            sled_id: sled_id.into(),
            hw_baseboard_id,
            baseboard_id: BaseboardId::from(baseboard.clone()),
            tq_epoch,
            state,
            time_created,
            time_modified,
            time_state_updated,
            generation: generation.into(),
        })
    }
}

/// Columns for sled expunge request state.
///
/// Gathered here so all the CHECK constraints can be enforced together.
#[derive(Debug)]
struct SledExpungeRequestStateColumns {
    state: DbSledExpungeRequestState,
    sp_slot: Option<SpMgsSlot>,
    sp_slot_source: Option<DbSledExpungeSpSlotSource>,
    power_off_outcome: Option<DbSledExpungePowerOffOutcome>,
    last_error: Option<String>,
    stop_reason: Option<String>,
    abort_kind: Option<DbTrustQuorumAbortKind>,
}

impl SledExpungeRequestStateColumns {
    /// Turns the columns into the domain type, [`SledExpungeRequestState`].
    ///
    /// The checks here correspond exactly to the CHECK constraints in the
    /// database. This can only return `None` if the database is corrupt and one
    /// or more CHECK constraints have been violated. (The actual error is
    /// returned via the `TryFrom` conversion.)
    ///
    /// Note that this doesn't check `sp_slot_is_sled_cubby` (slots 0 to 31).
    fn decode(&self) -> Option<SledExpungeRequestState> {
        let cubby = match (self.sp_slot, self.sp_slot_source) {
            (Some(slot), Some(source)) => Some(SledExpungeRecordedCubby {
                slot: **slot,
                source: source.into(),
            }),
            (None, None) => None,
            (Some(_), None) | (None, Some(_)) => return None,
        };
        let power_off = match (self.power_off_outcome, cubby) {
            (None, _) => None,
            (Some(DbSledExpungePowerOffOutcome::PoweredOff), Some(cubby)) => {
                Some(SledExpungePowerOff::PoweredOff { cubby })
            }
            (Some(DbSledExpungePowerOffOutcome::AlreadyOff), Some(cubby)) => {
                Some(SledExpungePowerOff::AlreadyOff { cubby })
            }
            (
                Some(DbSledExpungePowerOffOutcome::NotFound),
                last_known_cubby,
            ) => Some(SledExpungePowerOff::NotFound { last_known_cubby }),
            (
                Some(
                    DbSledExpungePowerOffOutcome::PoweredOff
                    | DbSledExpungePowerOffOutcome::AlreadyOff,
                ),
                None,
            ) => return None,
        };
        let abort_kind = match self.abort_kind {
            None => None,
            Some(DbTrustQuorumAbortKind::Operator) => {
                Some(SledExpungeAbortKind::Operator)
            }
            Some(DbTrustQuorumAbortKind::CoordinatorNotInService) => {
                Some(SledExpungeAbortKind::CoordinatorNotInService)
            }
            Some(DbTrustQuorumAbortKind::Prehistoric) => return None,
        };
        match self.state {
            DbSledExpungeRequestState::WaitingForTrustQuorum => {
                let (None, None, None) =
                    (power_off, &self.stop_reason, abort_kind)
                else {
                    return None;
                };
                Some(SledExpungeRequestState::WaitingForTrustQuorum {
                    cubby,
                    last_error: self.last_error.clone(),
                })
            }
            DbSledExpungeRequestState::PoweringOff => {
                let (None, None, None) =
                    (power_off, &self.stop_reason, abort_kind)
                else {
                    return None;
                };
                Some(SledExpungeRequestState::PoweringOff {
                    cubby,
                    last_error: self.last_error.clone(),
                })
            }
            DbSledExpungeRequestState::Expunging => {
                let (Some(power_off), None, None) =
                    (power_off, &self.stop_reason, abort_kind)
                else {
                    return None;
                };
                Some(SledExpungeRequestState::Expunging {
                    power_off,
                    last_error: self.last_error.clone(),
                })
            }
            DbSledExpungeRequestState::Done => {
                let (Some(power_off), None, None, None) = (
                    power_off,
                    &self.last_error,
                    &self.stop_reason,
                    abort_kind,
                ) else {
                    return None;
                };
                Some(SledExpungeRequestState::Done { power_off })
            }
            DbSledExpungeRequestState::Aborted => {
                let (None, None, Some(reason), Some(kind)) = (
                    power_off,
                    &self.last_error,
                    &self.stop_reason,
                    abort_kind,
                ) else {
                    return None;
                };
                Some(SledExpungeRequestState::Aborted {
                    cubby,
                    kind,
                    reason: reason.clone(),
                })
            }
            DbSledExpungeRequestState::InvariantViolation => {
                let (None, Some(reason), None) =
                    (&self.last_error, &self.stop_reason, abort_kind)
                else {
                    return None;
                };
                let power_off = match power_off {
                    Some(power_off) => {
                        SledExpungePowerOffProgress::Settled(power_off)
                    }
                    None => SledExpungePowerOffProgress::Pending { cubby },
                };
                Some(SledExpungeRequestState::InvariantViolation {
                    power_off,
                    reason: reason.clone(),
                })
            }
        }
    }
}
