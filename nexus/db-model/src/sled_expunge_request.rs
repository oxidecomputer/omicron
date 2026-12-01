// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::impl_enum_type;
use crate::HwBaseboardId;
use crate::SpMgsSlot;
use crate::typed_generation::DbTypedGeneration;
use crate::typed_uuid::DbTypedUuid;
use anyhow::anyhow;
use chrono::DateTime;
use chrono::Utc;
use iddqd::IdOrdMap;
use nexus_db_schema::schema::sled_expunge_request;
use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
use nexus_types::sled_expunge::SledExpungeCubbyPowerOffOutcome;
use nexus_types::sled_expunge::SledExpungePowerOff;
use nexus_types::sled_expunge::SledExpungePowerOffProgress;
use nexus_types::sled_expunge::SledExpungeRecordedCubby;
use nexus_types::sled_expunge::SledExpungeRequestState;
use nexus_types::sled_expunge::SledExpungeRequestStateKind;
use nexus_types::sled_expunge::SledExpungeSpSlotSource;
use omicron_common::api::external::Error;
use omicron_common::now_db_precision;
use omicron_generation_kinds::SledExpungeRequestGeneration;
use omicron_generation_kinds::SledExpungeRequestGenerationKind;
use omicron_uuid_kinds::DbBaseboardKind;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::RackKind;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledExpungeRequestKind;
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
        let all = SledExpungeRequestStateKind::ALL;
        let mut finished = [Self::Done; 3];
        let mut i = 0;
        let mut count = 0;
        while i < all.len() {
            if all[i].is_finished() {
                assert!(
                    count < finished.len(),
                    "there are more finished states than FINISHED can hold",
                );
                finished[count] = Self::from_kind(all[i]);
                count += 1;
            }
            i += 1;
        }
        assert!(
            count == finished.len(),
            "there are fewer finished states than FINISHED holds",
        );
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
    LiveScan => b"live_scan"
    FoundAfterAbsent => b"found_after_absent"
    Relocated => b"relocated"
);

impl From<SledExpungeSpSlotSource> for DbSledExpungeSpSlotSource {
    fn from(source: SledExpungeSpSlotSource) -> Self {
        match source {
            SledExpungeSpSlotSource::AtCreation(
                SledExpungeCreationSpSlotSource::Inventory,
            ) => Self::Inventory,
            SledExpungeSpSlotSource::AtCreation(
                SledExpungeCreationSpSlotSource::LiveScan,
            ) => Self::LiveScan,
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
            DbSledExpungeSpSlotSource::LiveScan => {
                Self::AtCreation(SledExpungeCreationSpSlotSource::LiveScan)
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
    OtherBoardPresent => b"other_board_present"
    NotPresent => b"not_present"
    AbsentAtCreation => b"absent_at_creation"
);

impl DbSledExpungePowerOffOutcome {
    fn cubby_outcome(&self) -> Option<SledExpungeCubbyPowerOffOutcome> {
        match self {
            Self::PoweredOff => {
                Some(SledExpungeCubbyPowerOffOutcome::PoweredOff)
            }
            Self::AlreadyOff => {
                Some(SledExpungeCubbyPowerOffOutcome::AlreadyOff)
            }
            Self::OtherBoardPresent => {
                Some(SledExpungeCubbyPowerOffOutcome::OtherBoardPresent)
            }
            Self::NotPresent => {
                Some(SledExpungeCubbyPowerOffOutcome::NotPresent)
            }
            Self::AbsentAtCreation => None,
        }
    }
}

impl From<SledExpungeCubbyPowerOffOutcome> for DbSledExpungePowerOffOutcome {
    fn from(outcome: SledExpungeCubbyPowerOffOutcome) -> Self {
        match outcome {
            SledExpungeCubbyPowerOffOutcome::PoweredOff => Self::PoweredOff,
            SledExpungeCubbyPowerOffOutcome::AlreadyOff => Self::AlreadyOff,
            SledExpungeCubbyPowerOffOutcome::OtherBoardPresent => {
                Self::OtherBoardPresent
            }
            SledExpungeCubbyPowerOffOutcome::NotPresent => Self::NotPresent,
        }
    }
}

impl From<SledExpungePowerOff> for DbSledExpungePowerOffOutcome {
    fn from(power_off: SledExpungePowerOff) -> Self {
        match power_off {
            SledExpungePowerOff::Cubby { cubby: _, outcome } => outcome.into(),
            SledExpungePowerOff::AbsentAtCreation => Self::AbsentAtCreation,
        }
    }
}

/// A row of the `sled_expunge_request` table.
///
/// Use [`Self::into_sled_expunge_request`] to decode a row into the domain
/// type.
#[derive(Queryable, Insertable, Selectable, Clone, Debug, PartialEq, Eq)]
#[diesel(table_name = sled_expunge_request)]
pub struct SledExpungeRequest {
    pub id: DbTypedUuid<SledExpungeRequestKind>,
    pub time_created: DateTime<Utc>,
    pub time_modified: DateTime<Utc>,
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
    /// This is NULL if and only if `sp_slot_source` is NULL. When it's set,
    /// it's between 0 and 31 (`sp_slot_is_sled_cubby`).
    pub sp_slot: Option<SpMgsSlot>,
    /// How we determined the cubby in `sp_slot`.
    pub sp_slot_source: Option<DbSledExpungeSpSlotSource>,
    /// The version of the rack membership change that removes the sled.
    pub tq_epoch: i64,
    /// See [`SledExpungeRequestStateKind`] for what each state means.
    pub state: DbSledExpungeRequestState,
    /// The time [`Self::state`] was last updated.
    pub time_state_updated: DateTime<Utc>,
    /// Set after the powering-off step settles.
    pub power_off_outcome: Option<DbSledExpungePowerOffOutcome>,
    /// Only set for unfinished requests (`last_error_only_if_unfinished`).
    ///
    /// See [`SledExpungeRequestState`] for what this may contain.
    pub last_error: Option<String>,
    /// Set if and only if the state is `invariant_violation`
    /// (`invariant_violation_reason_iff_invariant_violation`).
    ///
    /// See [`SledExpungeRequestState::InvariantViolation`] for what this may
    /// contain.
    pub invariant_violation_reason: Option<String>,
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
        let now = now_db_precision();
        Ok(Self {
            id: SledExpungeRequestUuid::new_v4().into(),
            time_created: now,
            time_modified: now,
            generation: SledExpungeRequestGeneration::new().into(),
            rack_id: rack_id.into(),
            sled_id: sled_id.into(),
            hw_baseboard_id: hw_baseboard_id.into(),
            sp_slot: cubby.map(|cubby| SpMgsSlot::from(cubby.slot)),
            sp_slot_source: cubby.map(|cubby| cubby.source.into()),
            tq_epoch,
            state: DbSledExpungeRequestState::WaitingForTrustQuorum,
            time_state_updated: now,
            power_off_outcome: None,
            last_error: None,
            invariant_violation_reason: None,
        })
    }

    pub fn id(&self) -> SledExpungeRequestUuid {
        self.id.into()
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
    invariant_violation_reason: Option<String>,
    time_state_updated: DateTime<Utc>,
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
        let power_off = match self.power_off_outcome {
            None => None,
            Some(outcome) => match (outcome.cubby_outcome(), cubby) {
                (Some(outcome), Some(cubby)) => {
                    Some(SledExpungePowerOff::Cubby { cubby, outcome })
                }
                (None, None) => Some(SledExpungePowerOff::AbsentAtCreation),
                (Some(_), None) | (None, Some(_)) => return None,
            },
        };
        match self.state {
            DbSledExpungeRequestState::WaitingForTrustQuorum => {
                let (None, None) =
                    (power_off, &self.invariant_violation_reason)
                else {
                    return None;
                };
                Some(SledExpungeRequestState::WaitingForTrustQuorum {
                    cubby,
                    last_error: self.last_error.clone(),
                })
            }
            DbSledExpungeRequestState::PoweringOff => {
                let (None, None) =
                    (power_off, &self.invariant_violation_reason)
                else {
                    return None;
                };
                Some(SledExpungeRequestState::PoweringOff {
                    cubby,
                    last_error: self.last_error.clone(),
                })
            }
            DbSledExpungeRequestState::Expunging => {
                let (Some(power_off), None) =
                    (power_off, &self.invariant_violation_reason)
                else {
                    return None;
                };
                Some(SledExpungeRequestState::Expunging {
                    power_off,
                    last_error: self.last_error.clone(),
                })
            }
            DbSledExpungeRequestState::Done => {
                let (Some(power_off), None, None) = (
                    power_off,
                    &self.last_error,
                    &self.invariant_violation_reason,
                ) else {
                    return None;
                };
                Some(SledExpungeRequestState::Done {
                    power_off,
                    time_completed: self.time_state_updated,
                })
            }
            DbSledExpungeRequestState::Aborted => {
                let (None, None, None) = (
                    power_off,
                    &self.last_error,
                    &self.invariant_violation_reason,
                ) else {
                    return None;
                };
                Some(SledExpungeRequestState::Aborted {
                    cubby,
                    time_completed: self.time_state_updated,
                })
            }
            DbSledExpungeRequestState::InvariantViolation => {
                let (None, Some(reason)) =
                    (&self.last_error, &self.invariant_violation_reason)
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
                    time_completed: self.time_state_updated,
                })
            }
        }
    }
}

impl SledExpungeRequest {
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
            id,
            time_created,
            time_modified,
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
            invariant_violation_reason,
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
            invariant_violation_reason,
            time_state_updated,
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
