// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods on [`Sled`]s.

use super::DataStore;
use super::SQL_BATCH_SIZE;
use crate::authz;
use crate::context::OpContext;
use crate::db;
use crate::db::datastore;
use crate::db::datastore::LocalStorageDisk;
use crate::db::datastore::ValidateTransition;
use crate::db::datastore::zpool::ZpoolGetForSledReservationResult;
use crate::db::model::AffinityPolicy;
use crate::db::model::Sled;
use crate::db::model::SledResourceVmm;
use crate::db::model::SledResourceVmmState;
use crate::db::model::SledState;
use crate::db::model::SledUpdate;
use crate::db::model::to_db_sled_policy;
use crate::db::model::to_db_typed_generation;
use crate::db::model::to_db_typed_uuid;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use crate::db::queries::disk::MAX_DISKS_PER_INSTANCE;
use crate::db::queries::sled_reservation::LocalStorageAllocation;
use crate::db::queries::sled_reservation::LocalStorageAllocationRequired;
use crate::db::queries::sled_reservation::SLED_INSERT_QUERY_SENTINELS;
use crate::db::queries::sled_reservation::SledFindTargetsRow;
use crate::db::queries::sled_reservation::sentinel_to_reason;
use crate::db::queries::sled_reservation::sled_find_targets_query;
use crate::db::queries::sled_reservation::sled_insert_resource_query;
use crate::db::true_or_cast_error::matches_sentinel;
use crate::db::update_and_check::{UpdateAndCheck, UpdateStatus};
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::Utc;
use diesel::dsl::sql;
use diesel::prelude::*;
use diesel::result::Error as DieselError;
use diesel::sql_types::BigInt;
use iddqd::IdOrdMap;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::TransactionError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::DbConnection;
use nexus_db_model::ApplySledFilterExt;
use nexus_db_model::DbTypedUuid;
use nexus_db_model::Resources;
use nexus_types::deployment::SledFilter;
use nexus_types::external_api::sled::{SledPolicy, SledProvisionPolicy};
use nexus_types::identity::Asset;
use nexus_types::trust_quorum::check_trust_quorum_allows_expunge;
use nonempty::NonEmpty;
use omicron_common::api::external;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::ResourceType;
use omicron_common::api::external::UpdateResult;
use omicron_common::api::external::http_pagination::PaginatedBy;
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::DiskUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::InstanceUuid;
use omicron_uuid_kinds::PropolisUuid;
use omicron_uuid_kinds::RackKind;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledKind;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::ZpoolUuid;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use sled_hardware_types::BaseboardId;
use slog::Logger;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::fmt;
use strum::IntoEnumIterator;
use thiserror::Error;
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq)]
pub enum SledReservationReason {
    /// The VMM will be reserved to run the instance, and could be a migration
    /// source in the future.
    Start,

    /// The VMM will be reserved as a migration destination.
    MigrationTarget,
}

impl fmt::Display for SledReservationReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SledReservationReason::Start => write!(f, "start"),
            SledReservationReason::MigrationTarget => {
                write!(f, "migration_target")
            }
        }
    }
}

impl From<SledReservationReason> for db::model::SledResourceVmmState {
    fn from(r: SledReservationReason) -> Self {
        match r {
            SledReservationReason::Start => {
                db::model::SledResourceVmmState::Active
            }

            SledReservationReason::MigrationTarget => {
                db::model::SledResourceVmmState::Target
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum SledReservationError {
    #[error(
        "Could not find any valid sled on which this instance can be placed"
    )]
    NotFound,
    #[error(
        "This instance belongs to an affinity group that requires it be placed \
         on more than one sled. Instances can only placed on a single sled, so \
         this is impossible to satisfy. Consider stopping other instances in \
         the affinity group."
    )]
    TooManyAffinityConstraints,
    #[error(
        "This instance belongs to an affinity group that requires it to be \
         placed on a sled, but also belongs to an anti-affinity group that \
         prevents it from being placed on that sled. These constraints are \
         contradictory. Consider stopping instances in those \
         affinity/anti-affinity groups, or changing group membership."
    )]
    ConflictingAntiAndAffinityConstraints,
    #[error(
        "This instance must be placed on a specific sled to co-locate it \
         with another instance in its affinity group, but that sled cannot \
         current accept this instance. Consider stopping other instances \
         in this instance's affinity groups, or changing its affinity \
         group membership."
    )]
    RequiredAffinitySledNotValid,
    #[error(
        "Instance VMM reservation for reason {reservation_reason} already made"
    )]
    ReservationExists { reservation_reason: SledReservationReason },
}

impl From<SledReservationError> for external::Error {
    fn from(err: SledReservationError) -> Self {
        let msg = format!("Failed to place instance: {err}");
        match err {
            // "NotFound" can be resolved by adding more capacity
            SledReservationError::NotFound
            // "RequiredAffinitySledNotValid" is *usually* the result of a
            // single sled filling up with several members of an Affinity group.
            //
            // It is also possible briefly when a sled with affinity groups is
            // being expunged with running VMMs, but "insufficient capacity" is
            // the much more common case.
            //
            // (Disambiguating these cases would require additional database
            // queries, hence why this isn't being done right now)
            | SledReservationError::RequiredAffinitySledNotValid => {
                external::Error::insufficient_capacity(&msg, &msg)
            },
            // The following cases are constraint violations due to excessive
            // affinity/anti-affinity groups -- even if additional capacity is
            // added, they won't be fixed. Return a 400 error to signify to the
            // caller that they're responsible for fixing these constraints.
            SledReservationError::TooManyAffinityConstraints
            | SledReservationError::ConflictingAntiAndAffinityConstraints => {
                external::Error::invalid_request(&msg)
            },
            // A concurrent request to place the same instance with the same
            // reservation type landed already. Change the user-facing messaging
            // for the external error.
            SledReservationError::ReservationExists { reservation_reason } => {
                match reservation_reason {
                    SledReservationReason::Start => {
                        external::Error::conflict("Instance already starting")
                    }

                    SledReservationReason::MigrationTarget => {
                        external::Error::conflict("Instance already migrating")
                    }
                }
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum SledReservationTransactionError {
    #[error(transparent)]
    Connection(#[from] Error),
    #[error(transparent)]
    Diesel(#[from] diesel::result::Error),
    #[error(transparent)]
    Reservation(#[from] SledReservationError),
}

#[derive(Debug, Default)]
struct SledTargetSets {
    targets: HashSet<SledUuid>,
    banned: HashSet<SledUuid>,
    unpreferred: HashSet<SledUuid>,
    required: HashSet<SledUuid>,
    preferred: HashSet<SledUuid>,
}

fn classify_sled_targets(
    rows: Vec<SledFindTargetsRow>,
    must_use_sleds: Option<&HashSet<SledUuid>>,
    must_not_use_sleds: Option<&HashSet<SledUuid>>,
) -> SledTargetSets {
    let mut sets = SledTargetSets::default();

    for row in rows {
        let sled_id = row.sled_id();

        if row.is_candidate {
            // If there is a Some list of sleds to select from, only add
            // this target if it is in that list. A None list means that any
            // sled could be a target.
            match must_use_sleds {
                Some(must_use_sleds) => {
                    if must_use_sleds.contains(&sled_id) {
                        sets.targets.insert(sled_id);
                    }
                }

                None => {
                    sets.targets.insert(sled_id);
                }
            }

            // If there is `Some(_)` list of sleds we must not use, _remove_
            // this target if it's in that list.
            //
            // We remove from `sets.targets` instead of adding to `sets.banned`
            // here because `banned` is specifically for anti-affinity rules
            // (and produces error messages as such). If we have a "must not use
            // sled", we silently skip it. (One use of this is to pick a VMM
            // migration destination sled that must not be the same as its
            // current source sled.)
            //
            // The order of this check relative to the `must_use_sleds` above is
            // intentional - if a sled is in both sets, we let
            // `must_not_use_sleds` take precedence. If we only have
            // `must_not_use_sleds`, this must be second in order to remove the
            // sled we unconditionally added as a target in the `None` branch
            // above.
            if let Some(must_not_use_sleds) = must_not_use_sleds {
                if must_not_use_sleds.contains(&sled_id) {
                    sets.targets.remove(&sled_id);
                }
            }
        }

        if let Some(policy) = row.affinity_policy {
            match policy {
                AffinityPolicy::Fail => sets.required.insert(sled_id),
                AffinityPolicy::Allow => sets.preferred.insert(sled_id),
            };
        }

        if let Some(policy) = row.anti_affinity_policy {
            match policy {
                AffinityPolicy::Fail => sets.banned.insert(sled_id),
                AffinityPolicy::Allow => sets.unpreferred.insert(sled_id),
            };
        }
    }

    sets
}

// Chooses a sled for reservation with the supplied constraints.
//
// - "targets": All possible sleds which might be selected.
// - "anti_affinity_sleds": All sleds which are anti-affine to
// our requested reservation.
// - "affinity_sleds": All sleds which are affine to our requested
// reservation.
//
// We use the following logic to calculate a desirable sled, given a possible
// set of "targets", and the information from affinity groups.
//
// # Rules vs Preferences
//
// Due to the flavors of "affinity policy", it's possible to bucket affinity
// choices into two categories: "rules" and "preferences". "rules" are affinity
// dispositions for or against sled placement that must be followed, and
// "preferences" are affinity dispositions that should be followed for sled
// selection, in order of "most preferential" to "least preferential".
//
// As example of a "rule" is "an anti-affinity group exists, containing a
// target sled, with affinity_policy = 'fail'".
//
// An example of a "preference" is "an anti-affinity group exists, containing a
// target sled, but the policy is 'allow'." We don't want to use it as a target,
// but we will if there are no other choices.
//
// We apply rules before preferences to ensure they are always respected.
// Furthermore, the evaluation of preferences is a target-seeking operation,
// which identifies the distinct sets of targets, and searches them in
// decreasing preference order.
//
// # Logic
//
// ## Background: Notation
//
// We use the following symbols for sets below:
// - ∩: Intersection of two sets (A ∩ B is "everything that exists in A and
// also exists in B").
// - ∖: difference of two sets (A ∖ B is "everything that exists in A that does
// not exist in B).
//
// We also use the following notation for brevity:
// - AA,P=Fail: All sleds containing instances that are part of an anti-affinity
//   group with policy = 'fail'.
// - AA,P=Allow: Same as above, but with policy = 'allow'.
// - A,P=Fail: All sleds containing instances that are part of an affinity group
//   with policy = 'fail'.
// - A,P=Allow: Same as above, but with policy = 'allow'.
//
// ## Affinity: Apply Rules
//
// - Targets := All viable sleds for instance placement
// - Banned := AA,P=Fail
// - Required := A,P=Fail
// - if Required.len() > 1: Fail (too many constraints).
// - if Required.len() == 1...
//   - ... if the entry exists in the "Banned" set: Fail
//     (contradicting constraints 'Banned' + 'Required')
//   - ... if the entry does not exist in "Targets": Fail
//     ('Required' constraint not satisfiable)
//   - ... if the entry does not exist in "Banned": Use it.
//
// If we have not yet picked a target, we can filter the set of targets to
// ignore "banned" sleds, and then apply preferences.
//
// - Targets := Targets ∖ Banned
//
// ## Affinity: Apply Preferences
//
// - Preferred := Targets ∩ A,P=Allow
// - Unpreferred := Targets ∩ AA,P=Allow
// - Both := Preferred ∩ Unpreferred
// - Preferred := Preferred ∖ Both
// - Unpreferred := Unpreferred ∖ Both
// - If Preferred isn't empty, pick a target from it.
// - Targets := Targets \ Unpreferred
// - If Targets isn't empty, pick a target from it.
// - If Unpreferred isn't empty, pick a target from it.
// - Fail, no targets are available.
fn pick_sled_reservation_target(
    log: &Logger,
    targets: &HashSet<SledUuid>,
    banned: &HashSet<SledUuid>,
    unpreferred: &HashSet<SledUuid>,
    required: &HashSet<SledUuid>,
    preferred: &HashSet<SledUuid>,
) -> Result<SledUuid, SledReservationError> {
    if !banned.is_empty() {
        info!(
            log,
            "anti-affinity policy prohibits placement on {} sleds", banned.len();
            "banned" => ?banned,
        );
    }
    if !required.is_empty() {
        info!(
            log,
            "affinity policy requires placement on {} sleds", required.len();
            "required" => ?required,
        );
    }

    if required.len() > 1 {
        return Err(SledReservationError::TooManyAffinityConstraints);
    }
    if let Some(required_id) = required.iter().next() {
        // If we have a "required" sled, it must be chosen.
        if banned.contains(&required_id) {
            return Err(
                SledReservationError::ConflictingAntiAndAffinityConstraints,
            );
        }
        if !targets.contains(&required_id) {
            return Err(SledReservationError::RequiredAffinitySledNotValid);
        }
        return Ok(*required_id);
    }

    // We have no "required" sleds, but might have preferences.
    let mut targets: HashSet<_> =
        targets.difference(&banned).cloned().collect();

    // Only consider "preferred" sleds that are viable targets
    let preferred: HashSet<_> =
        targets.intersection(&preferred).cloned().collect();
    // Only consider "unpreferred" sleds that are viable targets
    let mut unpreferred: HashSet<_> =
        targets.intersection(&unpreferred).cloned().collect();

    // If a target is both preferred and unpreferred, it is not considered
    // a part of either set.
    let both = preferred.intersection(&unpreferred).cloned().collect();

    // Grab a preferred target (which isn't also unpreferred) if one exists.
    if let Some(target) = preferred.difference(&both).cloned().next() {
        return Ok(target);
    }
    unpreferred = unpreferred.difference(&both).cloned().collect();
    targets = targets.difference(&unpreferred).cloned().collect();

    // Grab a target which not in the unpreferred set, if one exists.
    if let Some(target) = targets.iter().cloned().next() {
        return Ok(target);
    }

    // Grab a target from the unpreferred set, if one exists.
    if let Some(target) = unpreferred.iter().cloned().next() {
        return Ok(target);
    }
    return Err(SledReservationError::NotFound);
}

/// A local storage disk that needs a dataset allocation.
#[derive(Debug, Clone)]
struct LocalStorageRequest {
    /// The virtual disk requiring the allocation
    disk_id: DiskUuid,

    /// Disk size plus required dataset overhead, in bytes
    required_dataset_size: i64,
}

/// A zpool on the target sled that is a valid target for a local storage
/// allocation and is not already used by one of this instance's existing
/// allocations.
#[derive(Debug, Clone)]
struct LocalStorageCandidatePool {
    pool_id: ZpoolUuid,
    sled_id: SledUuid,
    rendezvous_local_storage_unencrypted_dataset_id: DatasetUuid,

    /// Bytes available for new allocations, see
    /// `ZpoolGetForSledReservationResult::headroom`
    headroom: i64,
}

/// Why no complete set of local storage allocations could be chosen for a
/// sled.
#[derive(Debug, thiserror::Error)]
enum LocalStorageUnsatisfiable {
    /// No disks required an allocation. Callers are expected to check for
    /// this case before choosing allocations.
    #[error("no disks require a local storage allocation")]
    NoAllocationsRequired,

    /// There are more disks requiring an allocation than usable pools: each
    /// disk needs a distinct pool.
    #[error(
        "{requests} disks require a local storage allocation, \
         but only {pools} pools are usable"
    )]
    NotEnoughPools { requests: usize, pools: usize },

    /// No unused pool fits this request. Requests are placed largest first,
    /// so when even the roomiest remaining pool (reported here) does not fit
    /// the request, no assignment of these requests to these pools exists.
    #[error(
        "disk {disk_id} requires {required_dataset_size} bytes, \
         but pool {pool_id} only has {headroom} bytes of headroom"
    )]
    RequestDoesNotFit {
        disk_id: DiskUuid,
        required_dataset_size: i64,
        pool_id: ZpoolUuid,
        headroom: i64,
    },
}

/// Pair each local storage request with a distinct pool, or return an error
/// if that isn't possible.
///
/// Place the requests largest-first, each on a pool chosen uniformly at
/// random from the unused pools that fit it. This either produces a valid
/// pairing or proves that none exists:
///
/// - A pool fits a request iff the request is strictly smaller than the
///   pool's free space, so any pool that fits a request also fits every
///   smaller request.
///
/// - Placing the largest remaining request on any pool that fits it therefore
///   does not inhibit subsequent requests. If a valid pairing uses that pool for
///   a different (necessarily smaller) subsequent request, that request can
///   instead use whichever pool the larger one would have taken.
///
/// - Applying that argument at each step down the sorted list means no
///   backtracking is needed. If some request has no fitting pool left, no
///   assignment of these requests to these pools exists at all.
///
/// A caller seeing an error can conclude that these requests cannot fit on
/// this sled at all, rather than needing to try other arrangements.
///
/// For a given rng state and inputs the output is deterministic; tests rely
/// on this by passing a seeded rng.
fn pair_local_storage_requests_to_pools(
    mut requests: Vec<LocalStorageRequest>,
    mut pools: Vec<LocalStorageCandidatePool>,
    rng: &mut StdRng,
) -> Result<NonEmpty<LocalStorageAllocation>, LocalStorageUnsatisfiable> {
    if requests.is_empty() {
        return Err(LocalStorageUnsatisfiable::NoAllocationsRequired);
    }

    // Each request requires a distinct pool.
    if requests.len() > pools.len() {
        return Err(LocalStorageUnsatisfiable::NotEnoughPools {
            requests: requests.len(),
            pools: pools.len(),
        });
    }

    requests.sort_by(|a, b| {
        b.required_dataset_size
            .cmp(&a.required_dataset_size)
            .then(a.disk_id.cmp(&b.disk_id))
    });

    let mut allocations = Vec::with_capacity(requests.len());

    for request in &requests {
        let fitting: Vec<usize> = (0..pools.len())
            .filter(|&i| request.required_dataset_size < pools[i].headroom)
            .collect();

        let Some(&choice) = fitting.choose(rng) else {
            // Requests are placed largest-first, so if not even the roomiest
            // remaining pool fits this request, no assignment of these
            // requests to these pools fits either.
            let roomiest = pools
                .iter()
                .max_by_key(|pool| pool.headroom)
                .expect("more pools than remaining requests");

            return Err(LocalStorageUnsatisfiable::RequestDoesNotFit {
                disk_id: request.disk_id,
                required_dataset_size: request.required_dataset_size,
                pool_id: roomiest.pool_id,
                headroom: roomiest.headroom,
            });
        };

        let pool = pools.swap_remove(choice);

        allocations.push(LocalStorageAllocation {
            disk_id: request.disk_id,

            local_storage_unencrypted_dataset_allocation_id:
                DatasetUuid::new_v4(),

            required_dataset_size: request.required_dataset_size,

            local_storage_unencrypted_dataset_id: pool
                .rendezvous_local_storage_unencrypted_dataset_id,

            pool_id: pool.pool_id,

            sled_id: pool.sled_id,
        });
    }

    // `requests` was checked non-empty above.
    NonEmpty::from_vec(allocations)
        .ok_or(LocalStorageUnsatisfiable::NoAllocationsRequired)
}

/// Choose a local storage allocation for every local storage disk of an
/// instance that does not have one, against a snapshot of the target sled's
/// zpools.
///
/// The returned allocations use distinct pools, and exclude any pool already
/// used by one of the instance's existing local storage allocations: local
/// storage for the same instance must not share zpools.
///
/// The snapshot is only advisory. `sled_insert_resource_query` re-validates
/// capacity and dataset/pool/sled/disk state atomically at insert time, and
/// inserts nothing if any check fails.
fn choose_local_storage_allocations(
    zpools_for_sled: &IdOrdMap<ZpoolGetForSledReservationResult>,
    local_storage_disks: &[LocalStorageDisk],
    rng: &mut StdRng,
) -> Result<NonEmpty<LocalStorageAllocation>, LocalStorageUnsatisfiable> {
    // Each disk either still needs an allocation, or already has one whose
    // pool (encrypted or unencrypted) is not eligible for further
    // allocations.
    let mut requests: Vec<LocalStorageRequest> = Vec::new();
    let mut used_pools: HashSet<ZpoolUuid> = HashSet::new();

    for disk in local_storage_disks {
        match &disk.local_storage_dataset_allocation {
            None => requests.push(LocalStorageRequest {
                disk_id: DiskUuid::from_untyped_uuid(disk.id()),
                required_dataset_size: disk.required_dataset_size(),
            }),

            Some(allocation) => {
                used_pools.insert(ZpoolUuid::from_untyped_uuid(
                    allocation.pool_id().into_untyped_uuid(),
                ));
            }
        }
    }

    let pools: Vec<LocalStorageCandidatePool> = zpools_for_sled
        .iter()
        .filter(|zpool_get_result| {
            !used_pools.contains(&zpool_get_result.pool.id())
        })
        .map(|zpool_get_result| LocalStorageCandidatePool {
            pool_id: zpool_get_result.pool.id(),
            sled_id: zpool_get_result.pool.sled_id(),
            rendezvous_local_storage_unencrypted_dataset_id: zpool_get_result
                .rendezvous_local_storage_unencrypted_dataset_id,
            headroom: zpool_get_result.headroom(),
        })
        .collect();

    pair_local_storage_requests_to_pools(requests, pools, rng)
}

/// Return true if any local storage disk still requiring an allocation has
/// been deleted, or is no longer attached to the given instance.
///
/// The reservation loop calls this when the insert query inserted zero rows,
/// to tell two situations apart: the zpool snapshot went stale (retry with a
/// fresh one), or a disk in the request went away (no sled can ever satisfy
/// this reservation, so fail now rather than retrying everywhere).
async fn any_request_disk_deleted_or_detached(
    conn: &async_bb8_diesel::Connection<DbConnection>,
    instance_id: InstanceUuid,
    local_storage_disks: &[LocalStorageDisk],
) -> LookupResult<bool> {
    use nexus_db_schema::schema::disk::dsl;

    let disk_ids: Vec<Uuid> = local_storage_disks
        .iter()
        .filter(|disk| disk.local_storage_dataset_allocation.is_none())
        .map(|disk| disk.id())
        .collect();

    let expected = disk_ids.len();

    let attach_instance_ids: Vec<Option<Uuid>> = dsl::disk
        .filter(dsl::id.eq_any(disk_ids))
        .filter(dsl::time_deleted.is_null())
        .select(dsl::attach_instance_id)
        .load_async(conn)
        .await
        .map_err(|e| {
            public_error_from_diesel(e, ErrorHandler::Server)
                .internal_context("selecting local storage disks failed")
        })?;

    // A missing row means the disk was deleted: soft-deleted rows are
    // filtered out above, and a hard-deleted row is gone entirely.
    if attach_instance_ids.len() != expected {
        return Ok(true);
    }

    Ok(attach_instance_ids.iter().any(|attach_instance_id| {
        *attach_instance_id != Some(instance_id.into_untyped_uuid())
    }))
}

#[cfg(test)]
mod local_storage_pairing_test {
    use super::*;

    use nexus_types::external_api::disk;
    use omicron_uuid_kinds::ExternalZpoolUuid;
    use omicron_uuid_kinds::PhysicalDiskUuid;
    use omicron_uuid_kinds::ProjectUuid;
    use proptest::prelude::*;

    fn request(disk_id: u128, size: i64) -> LocalStorageRequest {
        LocalStorageRequest {
            disk_id: DiskUuid::from_untyped_uuid(Uuid::from_u128(disk_id)),
            required_dataset_size: size,
        }
    }

    fn pool(pool_id: u128, headroom: i64) -> LocalStorageCandidatePool {
        LocalStorageCandidatePool {
            pool_id: ZpoolUuid::from_untyped_uuid(Uuid::from_u128(pool_id)),
            sled_id: SledUuid::from_untyped_uuid(Uuid::from_u128(0x51ed)),
            rendezvous_local_storage_unencrypted_dataset_id:
                DatasetUuid::from_untyped_uuid(Uuid::from_u128(pool_id)),
            headroom,
        }
    }

    fn test_rng() -> StdRng {
        StdRng::seed_from_u64(0)
    }

    /// An allocation fits only if it is strictly smaller than the pool's
    /// headroom, matching the comparison in `sled_insert_resource_query`.
    #[test]
    fn boundary_is_strict() {
        let err = pair_local_storage_requests_to_pools(
            vec![request(1, 100)],
            vec![pool(1, 100)],
            &mut test_rng(),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            LocalStorageUnsatisfiable::RequestDoesNotFit { .. }
        ));

        pair_local_storage_requests_to_pools(
            vec![request(1, 99)],
            vec![pool(1, 100)],
            &mut test_rng(),
        )
        .unwrap();
    }

    /// If our selection of local disk allocation always picked "the pool
    /// with the most free space first", this workload of allocations
    /// would reliably fail.
    ///
    /// Instead, our allocation pattern identifies all pools where a the
    /// largest disk request COULD fit, and then randomly picks from
    /// those options. This does make the selection non-deterministic
    /// (hence our supplied RNG).
    ///
    /// However, for the sake of a test, we're trying to validate
    /// that this works "well enough" - we use hard-coded RNGs for determinism,
    /// and then validate that "an overwhelming majority" pass.
    #[test]
    fn descending_workload_across_seeds() {
        // 774 GiB of headroom per pool, in bytes.
        let pool_headroom: i64 =
            external::ByteCount::from_gibibytes_u32(774).to_bytes() as i64;

        // Disk sizes in GiB, chosen so that seven rounds of these disks
        // nearly fill ten pools.
        const DISK_GIB: [u32; 7] = [388, 195, 98, 50, 26, 14, 8];

        // Compute each request's size (disk size plus dataset overhead)
        // through the same path production uses, so this workload stays in
        // sync with the overhead charged by DiskTypeLocalStorage::new.
        let request_sizes: Vec<i64> = DISK_GIB
            .iter()
            .enumerate()
            .map(|(i, gib)| {
                local_storage_disk(
                    Uuid::from_u128(i as u128 + 1),
                    external::ByteCount::from_gibibytes_u32(*gib),
                )
                .required_dataset_size()
            })
            .collect();

        let mut succeeded = 0;

        for seed in 0..100u64 {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut headrooms = [pool_headroom; 10];

            let all_rounds_placed = (0..7).all(|_| {
                let requests: Vec<LocalStorageRequest> = request_sizes
                    .iter()
                    .enumerate()
                    .map(|(i, size)| request(i as u128 + 1, *size))
                    .collect();

                let pools: Vec<LocalStorageCandidatePool> = headrooms
                    .iter()
                    .enumerate()
                    .map(|(i, headroom)| pool(i as u128 + 1, *headroom))
                    .collect();

                match pair_local_storage_requests_to_pools(
                    requests, pools, &mut rng,
                ) {
                    Ok(allocations) => {
                        for allocation in &allocations {
                            let i = usize::try_from(
                                allocation
                                    .pool_id
                                    .into_untyped_uuid()
                                    .as_u128()
                                    - 1,
                            )
                            .unwrap();
                            headrooms[i] -= allocation.required_dataset_size;
                        }
                        true
                    }
                    Err(_) => false,
                }
            });

            if all_rounds_placed {
                succeeded += 1;
            }
        }

        // The exact count depends on the rng draw pattern, so leave slack;
        // anything far from 100 means placement is systematically stranding
        // space. (At the time of writing, 99 of the 100 seeds succeed.)
        assert!(
            succeeded >= 90,
            "only {succeeded}/100 seeds placed the workload"
        );
    }

    /// Total free space is not the criterion: each request needs one pool
    /// that individually fits it.
    #[test]
    fn infeasible_despite_total_space() {
        let err = pair_local_storage_requests_to_pools(
            vec![request(1, 500), request(2, 500)],
            vec![pool(1, 1200), pool(2, 300)],
            &mut test_rng(),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            LocalStorageUnsatisfiable::RequestDoesNotFit { .. }
        ));
    }

    #[test]
    fn more_requests_than_pools() {
        let err = pair_local_storage_requests_to_pools(
            vec![request(1, 1), request(2, 1), request(3, 1)],
            vec![pool(1, 100), pool(2, 100)],
            &mut test_rng(),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            LocalStorageUnsatisfiable::NotEnoughPools { requests: 3, pools: 2 }
        ));

        let err = pair_local_storage_requests_to_pools(
            vec![request(1, 1)],
            vec![],
            &mut test_rng(),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            LocalStorageUnsatisfiable::NotEnoughPools { requests: 1, pools: 0 }
        ));
    }

    #[test]
    fn no_requests() {
        let err = pair_local_storage_requests_to_pools(
            vec![],
            vec![pool(1, 100)],
            &mut test_rng(),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            LocalStorageUnsatisfiable::NoAllocationsRequired
        ));
    }

    fn local_storage_disk(
        disk_id: Uuid,
        size: external::ByteCount,
    ) -> LocalStorageDisk {
        let params = disk::DiskCreate {
            identity: external::IdentityMetadataCreateParams {
                name: format!("disk-{disk_id}").parse().unwrap(),
                description: String::from("a local storage disk"),
            },

            disk_backend: disk::DiskBackend::Local {},

            size,
        };

        LocalStorageDisk::new(
            db::model::Disk::new(
                disk_id,
                ProjectUuid::new_v4(),
                &params,
                db::model::BlockSize::AdvancedFormat,
                db::model::DiskRuntimeState::new(),
                db::model::DiskType::LocalStorage,
            ),
            db::model::DiskTypeLocalStorage::new(disk_id, size).unwrap(),
        )
    }

    /// Disks that already have an allocation are not re-allocated, and the
    /// pools those allocations use are not eligible for the remaining disks.
    #[test]
    fn existing_allocations_reserve_their_pool() {
        let sled_id = SledUuid::new_v4();
        let pool_a = ZpoolUuid::new_v4();
        let pool_b = ZpoolUuid::new_v4();

        let mut zpools_for_sled = IdOrdMap::new();
        for pool_id in [pool_a, pool_b] {
            zpools_for_sled
                .insert_unique(ZpoolGetForSledReservationResult::new_for_test(
                    db::model::Zpool::new(
                        pool_id,
                        sled_id,
                        PhysicalDiskUuid::new_v4(),
                        external::ByteCount::from_gibibytes_u32(0).into(),
                    ),
                    i64::from(u32::MAX),
                    DatasetUuid::new_v4(),
                    0,
                    0,
                ))
                .unwrap();
        }

        let allocated_disk = {
            let mut disk = local_storage_disk(
                Uuid::new_v4(),
                external::ByteCount::from_gibibytes_u32(1),
            );
            disk.local_storage_dataset_allocation =
                Some(datastore::LocalStorageAllocation::Unencrypted(
                    db::model::LocalStorageUnencryptedDatasetAllocation::new_for_tests_only(
                        DatasetUuid::new_v4(),
                        Utc::now(),
                        DatasetUuid::new_v4(),
                        ExternalZpoolUuid::from_untyped_uuid(
                            pool_a.into_untyped_uuid(),
                        ),
                        sled_id,
                        external::ByteCount::from_gibibytes_u32(1).into(),
                    ),
                ));
            disk
        };

        let unallocated_disk = local_storage_disk(
            Uuid::new_v4(),
            external::ByteCount::from_gibibytes_u32(1),
        );
        let unallocated_disk_id = unallocated_disk.id();

        let allocations = choose_local_storage_allocations(
            &zpools_for_sled,
            &[allocated_disk, unallocated_disk],
            &mut test_rng(),
        )
        .unwrap();

        // Only the unallocated disk gets an allocation, and it lands on the
        // pool the existing allocation does not use.
        assert_eq!(allocations.len(), 1);
        assert_eq!(
            allocations[0].disk_id.into_untyped_uuid(),
            unallocated_disk_id,
        );
        assert_eq!(allocations[0].pool_id, pool_b);
    }

    /// Backtracking search for any assignment of requests to distinct
    /// fitting pools, used to check the greedy pairing against ground truth.
    fn matching_exists(
        requests: &[i64],
        pools: &[i64],
        used: &mut Vec<bool>,
    ) -> bool {
        let Some((first, rest)) = requests.split_first() else {
            return true;
        };

        for (i, headroom) in pools.iter().enumerate() {
            if !used[i] && first < headroom {
                used[i] = true;
                if matching_exists(rest, pools, used) {
                    return true;
                }
                used[i] = false;
            }
        }

        false
    }

    proptest! {
        /// The greedy pairing succeeds exactly when some valid assignment
        /// exists, and its output is well formed.
        #[test]
        fn greedy_matches_brute_force(
            request_sizes in proptest::collection::vec(0..16i64, 1..=6),
            pool_headrooms in proptest::collection::vec(0..16i64, 0..=8),
            seed in proptest::prelude::any::<u64>(),
        ) {
            let requests: Vec<LocalStorageRequest> = request_sizes
                .iter()
                .enumerate()
                .map(|(i, size)| request(i as u128 + 1, *size))
                .collect();

            let pools: Vec<LocalStorageCandidatePool> = pool_headrooms
                .iter()
                .enumerate()
                .map(|(i, headroom)| pool(i as u128 + 1, *headroom))
                .collect();

            let mut used = vec![false; pool_headrooms.len()];
            let expect_feasible = pool_headrooms.len() >= request_sizes.len()
                && matching_exists(&request_sizes, &pool_headrooms, &mut used);

            match pair_local_storage_requests_to_pools(
                requests,
                pools,
                &mut StdRng::seed_from_u64(seed),
            ) {
                Ok(allocations) => {
                    prop_assert!(expect_feasible);

                    prop_assert_eq!(allocations.len(), request_sizes.len());

                    let disk_ids: HashSet<DiskUuid> =
                        allocations.iter().map(|a| a.disk_id).collect();
                    prop_assert_eq!(disk_ids.len(), allocations.len());

                    let pool_ids: HashSet<ZpoolUuid> =
                        allocations.iter().map(|a| a.pool_id).collect();
                    prop_assert_eq!(pool_ids.len(), allocations.len());

                    for allocation in &allocations {
                        let headroom = pool_headrooms[usize::try_from(
                            allocation
                                .pool_id
                                .into_untyped_uuid()
                                .as_u128()
                                - 1,
                        )
                        .unwrap()];

                        prop_assert!(
                            allocation.required_dataset_size < headroom
                        );
                    }
                }

                Err(reason) => {
                    prop_assert!(
                        !expect_feasible,
                        "greedy failed ({reason}) but a valid assignment \
                        exists",
                    );
                }
            }
        }
    }
}

/// This constraint prevents an instance from having multiple sled_resource_vmm
/// records for the same reservation type.
const SINGLE_RESERVATION_CONSTRAINT: &'static str =
    "single_vmm_reservation_per_state";

/// Arguments to `sled_reservation_update_for_migrate_success`, which will set
/// the `active_vmm_id` record's state to `tombstoned` and the `target_vmm_id`
/// record's state to `active`.
pub struct MigrateSuccessUpdate {
    pub active_vmm_id: Uuid,
    pub target_vmm_id: Uuid,
    pub instance_id: Uuid,
}

#[derive(Queryable)]
pub struct SledVmmReservation {
    pub sled_id: DbTypedUuid<SledKind>,
    #[diesel(embed)]
    pub resources: Resources,
}

impl DataStore {
    /// Stores a new sled in the database.
    ///
    /// Returns an error if `sled_agent_gen` is stale, or the sled is
    /// decommissioned.
    pub async fn sled_upsert(
        &self,
        sled_update: SledUpdate,
    ) -> CreateResult<Sled> {
        use nexus_db_schema::schema::sled::dsl;
        // required for conditional upsert
        use diesel::query_dsl::methods::FilterDsl;

        let insertable_sled = sled_update.clone().into_insertable();
        let now = insertable_sled.time_modified();

        diesel::insert_into(dsl::sled)
            .values(insertable_sled)
            .on_conflict(dsl::id)
            .do_update()
            .set((
                dsl::time_modified.eq(now),
                dsl::ip.eq(sled_update.ip),
                dsl::port.eq(sled_update.port),
                dsl::repo_depot_port.eq(sled_update.repo_depot_port),
                dsl::rack_id.eq(sled_update.rack_id),
                dsl::is_scrimlet.eq(sled_update.is_scrimlet()),
                dsl::usable_hardware_threads
                    .eq(sled_update.usable_hardware_threads),
                dsl::usable_physical_ram.eq(sled_update.usable_physical_ram),
                dsl::reservoir_size.eq(sled_update.reservoir_size),
                dsl::cpu_family.eq(sled_update.cpu_family),
                dsl::sled_agent_gen
                    .eq(to_db_typed_generation(sled_update.sled_agent_gen)),
            ))
            .filter(
                dsl::sled_agent_gen
                    .lt(to_db_typed_generation(sled_update.sled_agent_gen)),
            )
            .filter(dsl::sled_state.ne(SledState::Decommissioned))
            .returning(Sled::as_returning())
            .get_result_async(&*self.pool_connection_unauthorized().await?)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::Conflict(
                        ResourceType::Sled,
                        &sled_update.id().to_string(),
                    ),
                )
            })
    }

    /// Returns true if a sled exists and is in-service, false if not.
    pub async fn check_sled_in_service(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
    ) -> Result<bool, Error> {
        let conn = &*self.pool_connection_authorized(&opctx).await?;
        Self::check_sled_in_service_on_connection(conn, sled_id)
            .await
            .map_err(|e| e.into_public_ignore_retries())
    }

    /// Returns true if a sled exists and is in-service, false if not.
    ///
    /// This function may be called from a transaction context.
    pub async fn check_sled_in_service_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        sled_id: SledUuid,
    ) -> Result<bool, TransactionError<Error>> {
        use nexus_db_schema::schema::sled::dsl;

        let sled_exists_and_in_service = diesel::select(diesel::dsl::exists(
            dsl::sled
                .filter(dsl::time_deleted.is_null())
                .filter(dsl::id.eq(to_db_typed_uuid(sled_id)))
                .sled_filter(SledFilter::InService),
        ))
        .get_result_async::<bool>(conn)
        .await?;

        Ok(sled_exists_and_in_service)
    }

    // Return the rack id of a commissioned sled if it exists, given its
    // `BaseboardId`.
    pub async fn sled_get_rack_id_if_commissioned_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        baseboard_id: &BaseboardId,
    ) -> Result<Option<RackUuid>, TransactionError<Error>> {
        use nexus_db_schema::schema::sled::dsl;
        let rack_id = dsl::sled
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::part_number.eq(baseboard_id.part_number.clone()))
            .filter(dsl::serial_number.eq(baseboard_id.serial_number.clone()))
            .sled_filter(SledFilter::Commissioned)
            .select(dsl::rack_id)
            .get_result_async::<DbTypedUuid<RackKind>>(conn)
            .await
            .optional()
            .map_err(TransactionError::Database)?;

        Ok(rack_id.map(RackUuid::from))
    }

    // Return the in-service sled if it exists in the given rack, given its
    // `BaseboardId`.
    pub async fn sled_get_in_service_by_baseboard_and_rack_id(
        &self,
        opctx: &OpContext,
        rack_id: RackUuid,
        baseboard_id: BaseboardId,
    ) -> Result<Option<Sled>, Error> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        let conn = &*self.pool_connection_authorized(opctx).await?;
        use nexus_db_schema::schema::sled::dsl;
        let sled = dsl::sled
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::part_number.eq(baseboard_id.part_number))
            .filter(dsl::serial_number.eq(baseboard_id.serial_number))
            .filter(dsl::rack_id.eq(rack_id.into_untyped_uuid()))
            .sled_filter(SledFilter::InService)
            .select(Sled::as_select())
            .get_result_async::<Sled>(conn)
            .await
            .optional()
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(sled)
    }

    /// Return the baseboards of every in-service sled in `rack_id`.
    pub async fn sled_list_in_service_baseboards_in_rack_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        rack_id: RackUuid,
    ) -> Result<BTreeSet<BaseboardId>, TransactionError<Error>> {
        use nexus_db_schema::schema::sled::dsl;
        let baseboards = dsl::sled
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::rack_id.eq(rack_id.into_untyped_uuid()))
            .sled_filter(SledFilter::InService)
            .select((dsl::part_number, dsl::serial_number))
            .load_async::<(String, String)>(conn)
            .await?;

        Ok(baseboards
            .into_iter()
            .map(|(part_number, serial_number)| BaseboardId {
                part_number,
                serial_number,
            })
            .collect())
    }

    pub async fn sled_list(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
        sled_filter: SledFilter,
    ) -> ListResultVec<Sled> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        use nexus_db_schema::schema::sled::dsl;
        paginated(dsl::sled, dsl::id, pagparams)
            .select(Sled::as_select())
            .sled_filter(sled_filter)
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// List all sleds, making as many queries as needed to get them all
    ///
    /// This should generally not be used in API handlers or other
    /// latency-sensitive contexts, but it can make sense in saga actions or
    /// background tasks.
    // TODO-correctness We currently _do_ use this method in API handlers
    // (specifically, the "update status" and "expunge precheck" endpoints).
    // This is okay in a single-rack world because we'll never need more than
    // one page to fetch at most 32 sleds, but we should fix this before we add
    // support for multirack (at which point this should have an
    // `opctx.check_complex_operations_allowed()?` guard).
    pub async fn sled_list_all_batched(
        &self,
        opctx: &OpContext,
        sled_filter: SledFilter,
    ) -> ListResultVec<Sled> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;

        let mut all_sleds = Vec::new();
        let mut paginator = Paginator::new(
            SQL_BATCH_SIZE,
            dropshot::PaginationOrder::Ascending,
        );
        while let Some(p) = paginator.next() {
            let batch = self
                .sled_list(opctx, &p.current_pagparams(), sled_filter)
                .await?;
            paginator = p.found_batch(&batch, &|s: &nexus_db_model::Sled| {
                s.id().into_untyped_uuid()
            });
            all_sleds.extend(batch);
        }
        Ok(all_sleds)
    }

    pub async fn sled_reservation_create(
        &self,
        opctx: &OpContext,
        instance_id: InstanceUuid,
        propolis_id: PropolisUuid,
        resources: db::model::Resources,
        constraints: db::model::SledReservationConstraints,
        reservation_reason: SledReservationReason,
    ) -> CreateResult<db::model::SledResourceVmm> {
        self.sled_reservation_create_inner(
            opctx,
            instance_id,
            propolis_id,
            resources,
            constraints,
            reservation_reason,
            &mut StdRng::from_os_rng(),
        )
        .await
        .map_err(|e| match e {
            SledReservationTransactionError::Connection(e) => e,
            SledReservationTransactionError::Diesel(e) => {
                public_error_from_diesel(e, ErrorHandler::Server)
            }
            SledReservationTransactionError::Reservation(e) => e.into(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn sled_reservation_create_inner(
        &self,
        opctx: &OpContext,
        instance_id: InstanceUuid,
        propolis_id: PropolisUuid,
        resources: db::model::Resources,
        constraints: db::model::SledReservationConstraints,
        reservation_reason: SledReservationReason,
        rng: &mut StdRng,
    ) -> Result<db::model::SledResourceVmm, SledReservationTransactionError>
    {
        let log = opctx.log.new(o!(
            "query" => "sled_reservation",
            "instance_id" => instance_id.to_string(),
            "reservation_reason" => reservation_reason.to_string(),
            "propolis_id" => propolis_id.to_string(),
        ));

        info!(&log, "sled reservation starting");

        let conn = self.pool_connection_authorized(opctx).await?;

        // Check if resource with a matching propolis ID already exists - if so,
        // return it.
        //
        // This check makes this function idempotent. Beyond this point, however
        // we rely on primary key constraints in the database to prevent
        // concurrent reservations for same propolis_id.
        use nexus_db_schema::schema::sled_resource_vmm::dsl as resource_dsl;
        let existing_resource = resource_dsl::sled_resource_vmm
            .filter(resource_dsl::id.eq(*propolis_id.as_untyped_uuid()))
            .select(SledResourceVmm::as_select())
            .get_result_async(&*conn)
            .await
            .optional()?;

        if let Some(existing_resource) = existing_resource {
            info!(
                &log,
                "existing {} sled reservation for this VMM ID",
                existing_resource.state,
            );

            return Ok(existing_resource);
        }

        // Get a list of local storage disks attached to this instance
        let local_storage_disks: Vec<LocalStorageDisk> = self
            .instance_list_disks_on_conn(
                &conn,
                instance_id.into_untyped_uuid(),
                &PaginatedBy::Name(DataPageParams {
                    marker: None,
                    direction: dropshot::PaginationOrder::Ascending,
                    limit: std::num::NonZeroU32::new(MAX_DISKS_PER_INSTANCE)
                        .unwrap(),
                }),
            )
            .await?
            .into_iter()
            .filter_map(|disk| match disk {
                db::datastore::Disk::LocalStorage(disk) => Some(disk),
                db::datastore::Disk::Crucible(_) => None,
            })
            .collect();

        // Gather constraints for the instance placement, starting with the
        // arguments to this function.
        let maybe_must_use_sleds: Option<HashSet<SledUuid>> =
            if let Some(must_select_from) = constraints.must_select_from() {
                let set = must_select_from.clone();
                info!(&log, "reservation constrained to sleds {set:?}");
                Some(set)
            } else {
                None
            };
        let maybe_must_not_use_sleds = constraints.must_not_select_from();

        // If any local storage disks have been allocated already, then this
        // constrains VMM placement and where other unallocated local storage
        // must be.
        let maybe_must_use_sleds = if !local_storage_disks.is_empty() {
            // Any local storage disk that was allocated already (encrypted or
            // unencrypted) will have a sled_id.
            let local_storage_allocation_sleds: HashSet<SledUuid> =
                local_storage_disks
                    .iter()
                    .filter_map(|disk| {
                        disk.local_storage_dataset_allocation
                            .as_ref()
                            .map(|allocation| allocation.sled_id())
                    })
                    .collect();

            if local_storage_allocation_sleds.is_empty() {
                // None of this instance's local storage disks have been
                // allocated yet.
                info!(&log, "no existing local storage allocations");
                maybe_must_use_sleds
            } else {
                info!(
                    &log,
                    "existing local storage allocations on sleds
                        {local_storage_allocation_sleds:?}"
                );

                if local_storage_allocation_sleds.len() != 1 {
                    warn!(
                        &log,
                        "more than one sled with local storage allocations!"
                    );

                    // It's an error for multiple sleds to host local storage
                    // disks for a single VMM, so return a conflict error here.
                    //
                    // This case can happen if a local storage disk was
                    // allocated on a sled, and then is detached from the
                    // instance whose VMM was on that sled, and then is attached
                    // to another instance that has some local storage disks
                    // that already have some allocations on another sled.
                    //
                    // TODO by the time this query has run that detach + attach
                    // has already occurred. Nexus should disallow attaching
                    // local storage disks to an instance that already has local
                    // storage disks if the allocations are on different sleds.
                    //
                    // TODO for clients to prevent such a scenario they would
                    // need to be aware of which sled a local storage disk's
                    // allocation is on, which means that information has to be
                    // exposed somehow in the Disk view.
                    return Err(SledReservationTransactionError::Connection(
                        Error::conflict(&format!(
                            "local storage disks for instance {instance_id} \
                            allocated on multiple sleds \
                            {local_storage_allocation_sleds:?}"
                        )),
                    ));
                }

                // If there's already a list of sleds to use, that must be
                // filtered further. Otherwise return the one sled that local
                // storage disks have already been allocated on.
                match maybe_must_use_sleds {
                    Some(mut must_use_sleds) => {
                        must_use_sleds.retain(|sled| {
                            local_storage_allocation_sleds.contains(&sled)
                        });
                        Some(must_use_sleds)
                    }

                    None => Some(local_storage_allocation_sleds),
                }
            }
        } else {
            // `local_storage_disks` is empty, so that does not have an impact
            // on the existing hash set
            info!(&log, "no attached local storage disks");
            maybe_must_use_sleds
        };

        // If filtering has removed all the sleds from the constraint, then we
        // cannot satisfy this allocation.
        if let Some(must_use_sleds) = &maybe_must_use_sleds {
            if must_use_sleds.is_empty() {
                error!(&log, "no sleds available after filtering");

                // Nothing will satisfy this allocation, return an error here.
                return Err(SledReservationTransactionError::Reservation(
                    SledReservationError::NotFound,
                ));
            }
        }

        // Query for the set of possible sleds using a CTE.
        //
        // Note that this is not transactional, to reduce contention.
        // However, that lack of transactionality means we need to validate
        // our constraints again when we later try to INSERT the reservation.
        let possible_sleds = sled_find_targets_query(
            instance_id,
            &resources,
            constraints.cpu_families(),
        )
        .get_results_async::<SledFindTargetsRow>(&*conn)
        .await?;

        // Translate the database results into a format which we can use to pick
        // a sled using more complex rules.
        //
        // See: `pick_sled_reservation_target(...)`
        let SledTargetSets {
            targets: mut sled_targets,
            mut banned,
            mut unpreferred,
            required,
            mut preferred,
        } = classify_sled_targets(
            possible_sleds,
            maybe_must_use_sleds.as_ref(),
            maybe_must_not_use_sleds,
        );

        // Prior to R18, all Disks using the encrypted local storage dataset
        // should have been deleted, and we will be revisiting how to do
        // encryption at rest. For now, bail out here if we're going to be
        // allocating an instance with a disk that is using the encrypted local
        // storage dataset.
        for local_storage_disk in &local_storage_disks {
            let Some(allocation) =
                &local_storage_disk.local_storage_dataset_allocation
            else {
                continue;
            };

            match allocation {
                datastore::LocalStorageAllocation::Unencrypted(_) => {
                    // ok, nothing to do here
                }

                datastore::LocalStorageAllocation::Encrypted(_) => {
                    error!(
                        &log,
                        "disk has an unsupported encrypted dataset allocation"
                    );

                    return Err(SledReservationTransactionError::Reservation(
                        SledReservationError::NotFound,
                    ));
                }
            }
        }

        info!(&log, "sled targets: {sled_targets:?}");

        let disks_needing_allocation = local_storage_disks
            .iter()
            .filter(|disk| disk.local_storage_dataset_allocation.is_none())
            .count();
        let local_storage_allocation_required = disks_needing_allocation > 0;

        info!(
            &log,
            "local_storage_allocation_required: \
                {local_storage_allocation_required}"
        );

        // We loop here because our attempts to INSERT may be violated by
        // concurrent operations. We'll respond by looking through a slightly
        // smaller set of possible sleds.
        //
        // In the uncontended case, however, we'll only iterate through this
        // loop once.

        loop {
            // Pick a reservation target, given the constraints we previously
            // saw in the database.
            let sled_target = pick_sled_reservation_target(
                &opctx.log,
                &sled_targets,
                &banned,
                &unpreferred,
                &required,
                &preferred,
            )?;

            info!(&log, "trying sled target {sled_target}");

            // Create a SledResourceVmm record, associate it with the target
            // sled.
            let resource = SledResourceVmm::new(
                propolis_id,
                instance_id,
                sled_target,
                resources.clone(),
                reservation_reason.clone().into(),
            );

            if !local_storage_allocation_required {
                info!(
                    &log,
                    "attempting to insert sled resource record";
                    "local_storage_required" => false,
                );

                // If no local storage allocation is required, then simply try
                // allocating a VMM to this sled.
                //
                // Try to INSERT the record. If this is still a valid target,
                // we'll use it. If it isn't a valid target, we'll shrink the
                // set of viable sled targets and try again.

                match sled_insert_resource_query(
                    &resource,
                    &LocalStorageAllocationRequired::No,
                )
                .execute_async(&*conn)
                .await
                {
                    Ok(rows_inserted) => {
                        if rows_inserted > 0 {
                            info!(&log, "reservation succeeded!");
                            return Ok(resource);
                        }
                    }

                    Err(diesel::result::Error::DatabaseError(
                        diesel::result::DatabaseErrorKind::UniqueViolation,
                        error_info,
                    )) if error_info.constraint_name()
                        == Some(SINGLE_RESERVATION_CONSTRAINT) =>
                    {
                        // The table already has a reservation for this instance
                        // id and reservation type.
                        return Err(
                            SledReservationTransactionError::Reservation(
                                SledReservationError::ReservationExists {
                                    reservation_reason,
                                },
                            ),
                        );
                    }

                    Err(e) => {
                        if let Some(sentinel) =
                            matches_sentinel(&e, &SLED_INSERT_QUERY_SENTINELS)
                        {
                            // The only part of the `insert_valid` section of
                            // the insertion query that can fail are the same
                            // places where these sentinels are cast and thrown
                            // as errors, as this branch does not have any
                            // requested local storage allocations. Ignore these
                            // and proceed to the next sled_target.
                            let reason = sentinel_to_reason(sentinel);
                            info!(
                                &log,
                                "reservation failed: {reason}";
                                "sentinel" => sentinel,
                            );
                        } else {
                            // The query failed, return this as an error
                            error!(
                                &log,
                                "sled reservation insert query failed";
                                "sled_target" => %sled_target,
                                "error" => InlineErrorChain::new(&e),
                            );
                            return Err(
                                SledReservationTransactionError::Diesel(e),
                            );
                        }
                    }
                };
            } else {
                // Local storage allocation is required. Choose an assignment
                // of unallocated disks to distinct zpools from a fresh
                // snapshot of the sled's zpools, then let the insert CTE
                // re-validate everything atomically. If the CTE inserts zero
                // rows, the snapshot went stale between the fetch and the
                // insert (concurrent reservations, crucible allocations, or
                // pool and dataset policy changes): take a new snapshot and
                // try again, a bounded number of times, before moving to the
                // next sled.
                let mut zpools_for_sled =
                    DataStore::zpool_get_for_sled_reservation_on_conn(
                        &conn,
                        &opctx,
                        sled_target,
                    )
                    .await?;

                // We only retry here when we fail due to a concurrent
                // reservation making our proposed allocation invalid. When this
                // happens, at least one of our proposed (disk, zpool) pairings
                // must no longer fit.
                //
                // In scenarios where concurrent actors are performing
                // allocations (and not freeing anything!), a pairing that stops
                // fitting never fits again. Since we'll only propose pairings
                // that fit on a newer snapshot, each failed attempt removes
                // one of these pairings.
                // There are only disks * zpools pairings, so the sled runs out
                // of pairings before this budget runs out.
                //
                // Admittedly: concurrent frees can revive pairings; under
                // sustained free-and-reallocate churn we may give up on the
                // sled before it theoretically could satisfy an allocation
                // request.
                let max_attempts =
                    disks_needing_allocation * zpools_for_sled.len();

                'attempts: for attempt in 0..max_attempts {
                    if attempt > 0 {
                        // The previous insert lost its race; take a fresh
                        // snapshot.
                        zpools_for_sled =
                            DataStore::zpool_get_for_sled_reservation_on_conn(
                                &conn,
                                &opctx,
                                sled_target,
                            )
                            .await?;
                    }

                    let allocations = match choose_local_storage_allocations(
                        &zpools_for_sled,
                        &local_storage_disks,
                        rng,
                    ) {
                        Ok(allocations) => allocations,

                        Err(
                            LocalStorageUnsatisfiable::NoAllocationsRequired,
                        ) => {
                            // This branch is only entered when at least one
                            // disk needs an allocation.
                            return Err(
                                SledReservationTransactionError::Connection(
                                    Error::internal_error(
                                        "local storage allocation required, \
                                        but no disks need an allocation",
                                    ),
                                ),
                            );
                        }

                        Err(reason) => {
                            // The greedy pairing failing means no assignment
                            // exists on this sled with the current data. Try
                            // another sled.
                            info!(
                                &log,
                                "sled {sled_target} cannot satisfy local \
                                storage allocations: {reason}",
                            );

                            break 'attempts;
                        }
                    };

                    info!(
                        &log,
                        "attempting to insert sled resource record";
                        "local_storage_required" => true,
                        "allocations" => ?allocations,
                    );

                    // Try to INSERT the record plus the new local storage
                    // allocations. If this is still a valid target and the new
                    // local storage allocations still fit, we'll use it. If it
                    // isn't a valid target, we'll shrink the set of viable sled
                    // targets and try again.
                    match sled_insert_resource_query(
                        &resource,
                        &LocalStorageAllocationRequired::Yes { allocations },
                    )
                    .execute_async(&*conn)
                    .await
                    {
                        Ok(rows_inserted) => {
                            if rows_inserted > 0 {
                                info!(&log, "reservation succeeded!");
                                return Ok(resource);
                            }

                            // Zero rows means one of the CTE's local storage
                            // validity checks failed even though our snapshot
                            // said everything fit (the sled-level checks all
                            // raise sentinel errors instead). Either the
                            // snapshot went stale, or a disk was deleted or
                            // detached concurrently. In the latter case no
                            // sled can ever satisfy this reservation, so fail
                            // now instead of retrying here and on every other
                            // sled.
                            if any_request_disk_deleted_or_detached(
                                &conn,
                                instance_id,
                                &local_storage_disks,
                            )
                            .await?
                            {
                                info!(
                                    &log,
                                    "local storage disk deleted or detached \
                                    during reservation",
                                );

                                return Err(
                                    SledReservationTransactionError::Reservation(
                                        SledReservationError::NotFound,
                                    ),
                                );
                            }

                            // Stale snapshot: take a fresh one and recompute.
                        }

                        Err(diesel::result::Error::DatabaseError(
                            diesel::result::DatabaseErrorKind::UniqueViolation,
                            error_info,
                        )) if error_info.constraint_name()
                            == Some(SINGLE_RESERVATION_CONSTRAINT) =>
                        {
                            // The table already has a reservation for this
                            // instance id and reservation_reason.
                            return Err(
                                SledReservationTransactionError::Reservation(
                                    SledReservationError::ReservationExists {
                                        reservation_reason,
                                    },
                                ),
                            );
                        }

                        Err(e) => {
                            if let Some(sentinel) = matches_sentinel(
                                &e,
                                &SLED_INSERT_QUERY_SENTINELS,
                            ) {
                                // Sentinels indicate a sled-level problem:
                                // concurrent reservations could have consumed
                                // enough hardware threads, RSS RAM, and/or
                                // reservoir RAM that this sled_target is no
                                // longer valid, or another instance landed
                                // here and now violates affinity or
                                // anti-affinity constraints. Recomputing the
                                // local storage assignment cannot help; pick
                                // another sled_target.

                                let reason = sentinel_to_reason(sentinel);
                                info!(
                                    &log,
                                    "reservation failed: {reason}";
                                    "sentinel" => sentinel,
                                );

                                break 'attempts;
                            } else {
                                // The query failed, return this as an error
                                error!(
                                    &log,
                                    "sled reservation insert query failed";
                                    "sled_target" => %sled_target,
                                    "error" => InlineErrorChain::new(&e),
                                );
                                return Err(
                                    SledReservationTransactionError::Diesel(e),
                                );
                            }
                        }
                    }
                }

                // Attempts exhausted or this sled cannot satisfy the
                // allocations; fall through to remove this sled from the
                // candidate set and try another.
            }

            sled_targets.remove(&sled_target);
            banned.remove(&sled_target);
            unpreferred.remove(&sled_target);
            preferred.remove(&sled_target);
        }
    }

    /// For a successful migration, change the active sled_resource_vmm's state
    /// to 'tombstoned' and the target sled_resource_vmm's state to 'active'
    pub async fn sled_reservation_update_for_migrate_success(
        &self,
        opctx: &OpContext,
        update: MigrateSuccessUpdate,
    ) -> UpdateResult<()> {
        let MigrateSuccessUpdate { active_vmm_id, target_vmm_id, instance_id } =
            update;

        use nexus_db_schema::schema::sled_resource_vmm::dsl as resource_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        // It would be nice to issue a single update that sets the states of
        // both active_vmm_id and target_vmm_id in the same statement, but we
        // can't: CockroachDB upholds the unique index that blocks out multiple
        // records with state `active` even if both of those would change in
        // that same statement, and what's frustrating is this depends on the
        // sorted order of the UUIDs. Sometimes that single UPDATE statement
        // would work, sometimes it wouldn't.
        //
        // Unfortunately, this has to be done in a transaction, explicitly
        // setting active_vmm_id's state to tombstoned first to ensure the swap
        // succeeds.

        self.transaction_retry_wrapper(
            "sled_reservation_update_for_migrate_success",
        )
        .transaction(&conn, |conn| async move {
            diesel::update(resource_dsl::sled_resource_vmm)
                .filter(resource_dsl::id.eq(active_vmm_id))
                .filter(resource_dsl::instance_id.eq(instance_id))
                .set(resource_dsl::state.eq(SledResourceVmmState::Tombstoned))
                .execute_async(&conn)
                .await?;

            diesel::update(resource_dsl::sled_resource_vmm)
                .filter(resource_dsl::id.eq(target_vmm_id))
                .filter(resource_dsl::instance_id.eq(instance_id))
                .set(resource_dsl::state.eq(SledResourceVmmState::Active))
                .execute_async(&conn)
                .await?;

            Ok(())
        })
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    pub async fn sled_reservation_delete(
        &self,
        opctx: &OpContext,
        vmm_id: PropolisUuid,
    ) -> DeleteResult {
        use nexus_db_schema::schema::sled_resource_vmm::dsl as resource_dsl;

        diesel::delete(resource_dsl::sled_resource_vmm)
            .filter(resource_dsl::id.eq(to_db_typed_uuid(vmm_id)))
            .execute_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    pub async fn sled_vmm_reservation_list(
        &self,
        opctx: &OpContext,
        sled_ids: &[SledUuid],
    ) -> ListResultVec<SledVmmReservation> {
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        use nexus_db_schema::schema::sled_resource_vmm::dsl;
        let sled_ids: Vec<Uuid> =
            sled_ids.iter().map(|id| id.into_untyped_uuid()).collect();
        dsl::sled_resource_vmm
            .filter(dsl::sled_id.eq_any(sled_ids))
            .group_by(dsl::sled_id)
            // SUM() returns NUMERIC; cast to INT8 so that we can deserialize
            // into Resources.
            .select((
                dsl::sled_id,
                (
                    sql::<BigInt>(
                        "CAST(SUM(sled_resource_vmm.hardware_threads) AS INT8)",
                    ),
                    sql::<BigInt>(
                        "CAST(SUM(sled_resource_vmm.rss_ram) AS INT8)",
                    ),
                    sql::<BigInt>(
                        "CAST(SUM(sled_resource_vmm.reservoir_ram) AS INT8)",
                    ),
                ),
            ))
            .load_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Sets the provision policy for this sled.
    ///
    /// Errors if the sled is not in service.
    ///
    /// Returns the previous policy.
    pub async fn sled_set_provision_policy(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
        policy: SledProvisionPolicy,
    ) -> Result<SledProvisionPolicy, external::Error> {
        match self
            .sled_set_policy_impl(
                opctx,
                authz_sled,
                SledPolicy::InService { provision_policy: policy },
                ValidateTransition::Yes,
            )
            .await
        {
            Ok(old_policy) => Ok(old_policy
                .provision_policy()
                .expect("only valid policy was in-service")),
            Err(error) => Err(error.into_external_error()),
        }
    }

    /// Marks a sled as expunged, as directed by the operator.
    ///
    /// This is an irreversible process! It should only be called after
    /// sufficient warning to the operator.
    ///
    /// This is idempotent, and it returns the old policy of the sled.
    ///
    /// Calling this function also implicitly marks the disks attached to a sled
    /// as "expunged".
    pub async fn sled_set_policy_to_expunged(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
    ) -> Result<SledPolicy, external::Error> {
        self.sled_set_policy_impl(
            opctx,
            authz_sled,
            SledPolicy::Expunged,
            ValidateTransition::Yes,
        )
        .await
        .map_err(|error| error.into_external_error())
    }

    pub(super) async fn sled_set_policy_impl(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
        new_sled_policy: SledPolicy,
        check: ValidateTransition,
    ) -> Result<SledPolicy, TransitionError> {
        opctx.authorize(authz::Action::Modify, authz_sled).await?;

        let sled_id = authz_sled.id();
        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;
        let policy = self
            .transaction_retry_wrapper("sled_set_policy")
            .transaction(&conn, |conn| {
                let err = err.clone();

                async move {
                    Self::sled_set_policy_conn(
                        &conn,
                        sled_id,
                        new_sled_policy,
                        check,
                        &err,
                    )
                    .await
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    return err;
                }
                TransitionError::from(public_error_from_diesel(
                    e,
                    ErrorHandler::Server,
                ))
            })?;
        Ok(policy)
    }

    /// Load up the trust quorum configuration, ensure that it allows this sled
    /// to be expunged, and expunge it if it does.
    ///
    /// This method is idempotent: if the sled is already expunged, it returns
    /// `Ok(SledPolicy::Expunged)`. (The upcoming background task that's part of
    /// RFD 747 relies on this behavior.)
    pub async fn sled_set_policy_to_expunged_if_trust_quorum_allows(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
        authz_tq: &authz::TrustQuorumConfig,
        baseboard_id: &BaseboardId,
    ) -> Result<SledPolicy, external::Error> {
        opctx.authorize(authz::Action::Modify, authz_sled).await?;
        opctx.authorize(authz::Action::Read, authz_tq).await?;

        let sled_id = authz_sled.id();
        let rack_id = authz_tq.rack().id();
        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;
        self.transaction_retry_wrapper(
            "sled_set_policy_to_expunged_if_trust_quorum_allows",
        )
        .transaction(&conn, |conn| {
            let err = err.clone();

            async move {
                let current = Self::sled_get_live_conn(&conn, sled_id).await?;
                // If the sled is already expunged, skip the trust quorum check.
                // This way, expungement is idempotent.
                let already_expunged = match current.as_ref().map(Sled::policy)
                {
                    Some(SledPolicy::Expunged) => true,
                    Some(SledPolicy::InService { .. }) | None => false,
                };
                if !already_expunged {
                    async {
                        let (config, _) =
                            Self::tq_load_latest_possible_committed_config_conn(
                                &conn, rack_id,
                            )
                            .await?;
                        check_trust_quorum_allows_expunge(
                            sled_id,
                            baseboard_id,
                            &config,
                        )?;
                        Ok::<_, TransactionError<Error>>(())
                    }
                    .await
                    .map_err(|error| match error {
                        TransactionError::Database(error) => error,
                        TransactionError::CustomError(error) => {
                            err.bail(TransitionError::External(error))
                        }
                    })?;
                }

                Self::sled_set_policy_conn(
                    &conn,
                    sled_id,
                    SledPolicy::Expunged,
                    ValidateTransition::Yes,
                    &err,
                )
                .await
            }
        })
        .await
        .map_err(|e| {
            if let Some(err) = err.take() {
                return err;
            }
            TransitionError::from(public_error_from_diesel(
                e,
                ErrorHandler::Server,
            ))
        })
        .map_err(|error| error.into_external_error())
    }

    pub(super) async fn sled_get_live_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        sled_id: SledUuid,
    ) -> Result<Option<Sled>, DieselError> {
        use nexus_db_schema::schema::sled::dsl;
        dsl::sled
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::id.eq(to_db_typed_uuid(sled_id)))
            .select(Sled::as_select())
            .get_result_async(conn)
            .await
            .optional()
    }

    async fn sled_set_policy_conn(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        sled_id: SledUuid,
        new_sled_policy: SledPolicy,
        check: ValidateTransition,
        err: &OptionalError<TransitionError>,
    ) -> Result<SledPolicy, DieselError> {
        let sled_id = to_db_typed_uuid(sled_id);
        let t = SledTransition::Policy(new_sled_policy);
        let valid_old_policies = t.valid_old_policies();
        let valid_old_states = t.valid_old_states();

        use nexus_db_schema::schema::sled::dsl;
        let query = diesel::update(dsl::sled)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::id.eq(sled_id));

        let query = match check {
            ValidateTransition::Yes => query
                .filter(dsl::sled_policy.eq_any(
                    valid_old_policies.into_iter().map(to_db_sled_policy),
                ))
                .filter(
                    dsl::sled_state.eq_any(valid_old_states.iter().copied()),
                )
                .into_boxed(),
            #[cfg(test)]
            ValidateTransition::No => query.into_boxed(),
        };

        let query = query
            .set((
                dsl::sled_policy.eq(to_db_sled_policy(new_sled_policy)),
                dsl::time_modified.eq(Utc::now()),
            ))
            .check_if_exists::<Sled>(sled_id);

        let result = query.execute_and_check(conn).await?;

        let old_policy = match (check, result.status) {
            (ValidateTransition::Yes, UpdateStatus::Updated) => {
                result.found.policy()
            }
            (ValidateTransition::Yes, UpdateStatus::NotUpdatedButExists) => {
                // Two reasons this can happen:
                // 1. An idempotent update: this is treated as a
                //    success.
                // 2. Invalid state transition: a failure.
                //
                // To differentiate between the two, check that the
                // new policy is the same as the old policy, and
                // that the old state is valid.
                if result.found.policy() == new_sled_policy
                    && valid_old_states.contains(&result.found.state())
                {
                    result.found.policy()
                } else {
                    return Err(err.bail(TransitionError::InvalidTransition {
                        current: result.found,
                        transition: SledTransition::Policy(new_sled_policy),
                    }));
                }
            }
            #[cfg(test)]
            (ValidateTransition::No, _) => result.found.policy(),
        };

        // When a sled is expunged, the associated disks with that
        // sled should also be implicitly set to expunged.
        let new_disk_policy = match new_sled_policy {
            SledPolicy::InService { .. } => None,
            SledPolicy::Expunged => {
                Some(nexus_db_model::PhysicalDiskPolicy::Expunged)
            }
        };
        if let Some(new_disk_policy) = new_disk_policy {
            use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
            diesel::update(physical_disk_dsl::physical_disk)
                .filter(physical_disk_dsl::time_deleted.is_null())
                .filter(physical_disk_dsl::sled_id.eq(sled_id))
                .set(physical_disk_dsl::disk_policy.eq(new_disk_policy))
                .execute_async(conn)
                .await?;
        }

        Ok(old_policy)
    }

    /// Marks the state of the sled as decommissioned, as believed by Nexus.
    ///
    /// This is an irreversible process! It should only be called after all
    /// resources previously on the sled have been migrated over.
    ///
    /// This is idempotent, and it returns the old state of the sled.
    ///
    /// # Errors
    ///
    /// This method returns an error if the sled policy is not a state that is
    /// valid to decommission from (i.e. if [`SledPolicy::is_decommissionable`]
    /// returns `false`).
    pub async fn sled_set_state_to_decommissioned(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
    ) -> Result<SledState, TransitionError> {
        self.sled_set_state_impl(
            opctx,
            authz_sled,
            SledState::Decommissioned,
            ValidateTransition::Yes,
        )
        .await
    }

    pub(super) async fn sled_set_state_impl(
        &self,
        opctx: &OpContext,
        authz_sled: &authz::Sled,
        new_sled_state: SledState,
        check: ValidateTransition,
    ) -> Result<SledState, TransitionError> {
        use nexus_db_schema::schema::sled::dsl;

        opctx.authorize(authz::Action::Modify, authz_sled).await?;

        let sled_id = to_db_typed_uuid(authz_sled.id());
        let err = OptionalError::new();
        let conn = self.pool_connection_authorized(opctx).await?;
        let old_state = self
            .transaction_retry_wrapper("sled_set_state")
            .transaction(&conn, |conn| {
                let err = err.clone();

                async move {
                    let query = diesel::update(dsl::sled)
                        .filter(dsl::time_deleted.is_null())
                        .filter(dsl::id.eq(sled_id));

                    let t = SledTransition::State(new_sled_state);
                    let valid_old_policies = t.valid_old_policies();
                    let valid_old_states = t.valid_old_states();

                    let query = match check {
                        ValidateTransition::Yes => query
                            .filter(
                                dsl::sled_policy.eq_any(
                                    valid_old_policies
                                        .iter()
                                        .copied()
                                        .map(to_db_sled_policy),
                                ),
                            )
                            .filter(dsl::sled_state.eq_any(valid_old_states))
                            .into_boxed(),
                        #[cfg(test)]
                        ValidateTransition::No => query.into_boxed(),
                    };

                    let query = query
                        .set((
                            dsl::sled_state.eq(new_sled_state),
                            dsl::time_modified.eq(Utc::now()),
                        ))
                        .check_if_exists::<Sled>(sled_id);

                    let result = query.execute_and_check(&conn).await?;

                    let old_state = match (check, result.status) {
                        (ValidateTransition::Yes, UpdateStatus::Updated) => {
                            result.found.state()
                        }
                        (
                            ValidateTransition::Yes,
                            UpdateStatus::NotUpdatedButExists,
                        ) => {
                            // Two reasons this can happen:
                            // 1. An idempotent update: this is treated as a
                            //    success.
                            // 2. Invalid state transition: a failure.
                            //
                            // To differentiate between the two, check that the
                            // new state is the same as the old state, and the
                            // found policy is valid.
                            if result.found.state() == new_sled_state
                                && valid_old_policies
                                    .contains(&result.found.policy())
                            {
                                result.found.state()
                            } else {
                                return Err(err.bail(
                                    TransitionError::InvalidTransition {
                                        current: result.found,
                                        transition: SledTransition::State(
                                            new_sled_state,
                                        ),
                                    },
                                ));
                            }
                        }
                        #[cfg(test)]
                        (ValidateTransition::No, _) => result.found.state(),
                    };

                    // When a sled is decommissioned, the associated disks with
                    // that sled should also be implicitly set to
                    // decommissioned.
                    //
                    // We use an explicit `match` to force ourselves to consider
                    // disk state if we add any addition sled states in the
                    // future.
                    let new_disk_state = match new_sled_state {
                        SledState::Active => None,
                        SledState::Decommissioned => Some(
                            nexus_db_model::PhysicalDiskState::Decommissioned,
                        ),
                    };
                    if let Some(new_disk_state) = new_disk_state {
                        use nexus_db_schema::schema::physical_disk::dsl as physical_disk_dsl;
                        diesel::update(physical_disk_dsl::physical_disk)
                            .filter(physical_disk_dsl::time_deleted.is_null())
                            .filter(physical_disk_dsl::sled_id.eq(sled_id))
                            .set(
                                physical_disk_dsl::disk_state
                                    .eq(new_disk_state),
                            )
                            .execute_async(&conn)
                            .await?;
                    }

                    Ok(old_state)
                }
            })
            .await
            .map_err(|e| {
                if let Some(err) = err.take() {
                    return err;
                }
                TransitionError::from(public_error_from_diesel(
                    e,
                    ErrorHandler::Server,
                ))
            })?;

        Ok(old_state)
    }
}

// ---
// State transition validators
// ---

// The functions in this section return the old policies or states that are
// valid for a new policy or state, except idempotent transitions.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SledTransition {
    Policy(SledPolicy),
    State(SledState),
}

impl SledTransition {
    /// Returns the list of valid old policies, other than the provided one
    /// (which is always considered valid).
    ///
    /// For a more descriptive listing of valid transitions, see
    /// `test_sled_transitions`.
    fn valid_old_policies(&self) -> Vec<SledPolicy> {
        use SledPolicy::*;
        use SledProvisionPolicy::*;
        use SledState::*;

        match self {
            SledTransition::Policy(new_policy) => match new_policy {
                InService { provision_policy: Provisionable } => {
                    vec![InService { provision_policy: NonProvisionable }]
                }
                InService { provision_policy: NonProvisionable } => {
                    vec![InService { provision_policy: Provisionable }]
                }
                Expunged => SledProvisionPolicy::iter()
                    .map(|provision_policy| InService { provision_policy })
                    .collect(),
            },
            SledTransition::State(state) => {
                match state {
                    Active => {
                        // Any policy is valid for the active state.
                        SledPolicy::iter().collect()
                    }
                    Decommissioned => {
                        SledPolicy::all_decommissionable().to_vec()
                    }
                }
            }
        }
    }

    /// Returns the list of valid old states, other than the provided one
    /// (which is always considered valid).
    ///
    /// For a more descriptive listing of valid transitions, see
    /// `test_sled_transitions`.
    fn valid_old_states(&self) -> Vec<SledState> {
        use SledState::*;

        match self {
            SledTransition::Policy(_) => {
                // Policies can only be transitioned in the active state. (In
                // the future, this will include other non-decommissioned
                // states.)
                vec![Active]
            }
            SledTransition::State(state) => match state {
                Active => vec![],
                Decommissioned => vec![Active],
            },
        }
    }
}

impl fmt::Display for SledTransition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SledTransition::Policy(policy) => {
                write!(f, "policy \"{}\"", policy)
            }
            SledTransition::State(state) => write!(f, "state \"{}\"", state),
        }
    }
}

impl IntoEnumIterator for SledTransition {
    type Iterator = std::vec::IntoIter<Self>;

    fn iter() -> Self::Iterator {
        let v: Vec<_> = SledPolicy::iter()
            .map(SledTransition::Policy)
            .chain(SledState::iter().map(SledTransition::State))
            .collect();
        v.into_iter()
    }
}

/// An error that occurred while setting a policy or state.
#[derive(Debug, Error)]
#[must_use]
pub enum TransitionError {
    /// The state transition check failed.
    ///
    /// The sled is returned.
    #[error(
        "sled id {} has current policy \"{}\" and state \"{}\" \
        and the transition to {} is not permitted",
        .current.id(),
        .current.policy(),
        .current.state(),
        .transition,
    )]
    InvalidTransition {
        /// The current sled as fetched from the database.
        current: Sled,

        /// The new policy or state that was attempted.
        transition: SledTransition,
    },

    /// Some other kind of error occurred.
    #[error("database error")]
    External(#[from] external::Error),
}

impl TransitionError {
    fn into_external_error(self) -> external::Error {
        match self {
            TransitionError::InvalidTransition { .. } => {
                external::Error::conflict(self.to_string())
            }
            TransitionError::External(e) => e.clone(),
        }
    }

    #[cfg(test)]
    pub(super) fn ensure_invalid_transition(self) -> anyhow::Result<()> {
        match self {
            TransitionError::InvalidTransition { .. } => Ok(()),
            TransitionError::External(e) => Err(anyhow::anyhow!(e)
                .context("expected invalid transition, got other error")),
        }
    }
}

#[cfg(test)]
pub(in crate::db::datastore) mod test {
    use super::*;
    use crate::db;
    use crate::db::datastore::SledBpAvailabilityUpsertOutcome;
    use crate::db::datastore::SledBpAvailabilityWrite;
    use crate::db::datastore::SledBpAvailabilityWriteOutcome;
    use crate::db::datastore::test_utils::{
        Expected, IneligibleSleds, sled_set_policy, sled_set_state,
    };
    use crate::db::model::ByteCount;
    use crate::db::model::SqlU32;
    use crate::db::model::Zpool;
    use crate::db::model::to_db_typed_uuid;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::helpers::SledUpdateBuilder;
    use crate::db::pub_test_utils::helpers::create_affinity_group;
    use crate::db::pub_test_utils::helpers::create_anti_affinity_group;
    use crate::db::pub_test_utils::helpers::create_project;
    use crate::db::pub_test_utils::helpers::sled_upsert_expect_filtered;
    use crate::db::pub_test_utils::helpers::sled_upsert_expect_written;
    use crate::db::pub_test_utils::helpers::sled_upsert_for_baseboard;
    use crate::db::pub_test_utils::helpers::small_resource_request;
    use crate::db::pub_test_utils::simulated_sleds::apply_sled_bp_availability;
    use crate::db::pub_test_utils::simulated_sleds::initialize_sled_bp_availability;
    use crate::db::pub_test_utils::simulated_sleds::sled_updates_from_system;
    use crate::db::pub_test_utils::simulated_sleds::test_sled_resources;
    use crate::db::pub_test_utils::simulated_sleds::upsert_sleds_from_system;
    use crate::db::queries::ALLOW_FULL_TABLE_SCAN_SQL;
    use crate::db::queries::sled_reservation::BANNED_SLEDS_SENTINEL;
    use crate::db::queries::sled_reservation::REQUIRED_SLEDS_SENTINEL;
    use crate::db::queries::sled_reservation::SLED_BP_AVAILABLE_SENTINEL;
    use crate::db::queries::sled_reservation::SLED_HAS_SPACE_SENTINEL;
    use anyhow::{Context, Result};
    use async_bb8_diesel::AsyncConnection;
    use async_bb8_diesel::AsyncSimpleConnection;
    use itertools::Itertools;
    use nexus_db_lookup::LookupPath;
    use nexus_db_model::PhysicalDiskKind;
    use nexus_db_model::PhysicalDiskPolicy;
    use nexus_db_model::PhysicalDiskState;
    use nexus_db_model::SledBlueprintAvailabilityInput;
    use nexus_db_model::SledBpAvailabilityState;
    use nexus_db_model::{InstanceCpuPlatform, PhysicalDisk};
    use nexus_reconfigurator_planning::blueprint_builder::BlueprintBuilder;
    use nexus_reconfigurator_planning::example::ExampleSystem;
    use nexus_reconfigurator_planning::example::ExampleSystemBuilder;
    use nexus_reconfigurator_planning::planner::PlannerRng;
    use nexus_reconfigurator_planning::system::SimulatedSledResources;
    use nexus_types::deployment::Blueprint;
    use nexus_types::deployment::BlueprintSledUpdateDispositionKind;
    use nexus_types::deployment::BlueprintSource;
    use nexus_types::deployment::ReconfiguratorDisruptionPolicy;
    use nexus_types::deployment::ReflectsCollection;
    use nexus_types::external_api::{affinity, disk, instance};
    use nexus_types::identity::Asset;
    use nexus_types::identity::Resource;
    use omicron_common::address::Ipv6Subnet;
    use omicron_common::api::external;
    use omicron_generation_kinds::SledRegistrationGeneration;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::AffinityGroupUuid;
    use omicron_uuid_kinds::AntiAffinityGroupUuid;
    use omicron_uuid_kinds::BlueprintUuid;
    use omicron_uuid_kinds::CollectionUuid;
    use omicron_uuid_kinds::ExternalZpoolUuid;
    use omicron_uuid_kinds::GenericUuid;
    use omicron_uuid_kinds::PhysicalDiskUuid;
    use omicron_uuid_kinds::SledUuid;
    use predicates::{BoxPredicate, prelude::*};
    use sled_agent_types::inventory::SledCpuFamily;
    use sled_agent_types::inventory::WicketSshAuth;
    use sled_agent_types::inventory::ZpoolHealth;
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::net::Ipv6Addr;
    use std::net::SocketAddrV6;

    #[tokio::test]
    async fn test_sled_get_in_service_by_baseboard_and_rack_id() {
        let logctx = dev::test_setup_log(
            "test_sled_get_in_service_by_baseboard_and_rack_id",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let rack_id = RackUuid::new_v4();
        let baseboard_id = BaseboardId {
            part_number: "test-part".to_string(),
            serial_number: "test-serial".to_string(),
        };
        let lookup = async |rack_id| {
            datastore
                .sled_get_in_service_by_baseboard_and_rack_id(
                    opctx,
                    rack_id,
                    baseboard_id.clone(),
                )
                .await
                .expect("looked up sled by baseboard")
                .map(|sled| sled.id())
        };

        let sled_id =
            sled_upsert_for_baseboard(datastore, rack_id, &baseboard_id)
                .await
                .id();
        let (authz_sled, _) = LookupPath::new(opctx, datastore)
            .sled_id(sled_id)
            .fetch_for(authz::Action::Modify)
            .await
            .expect("looked up sled");

        assert_eq!(lookup(rack_id).await, Some(sled_id));
        assert_eq!(lookup(RackUuid::new_v4()).await, None);

        // Non-provisionable is still in service.
        datastore
            .sled_set_provision_policy(
                opctx,
                &authz_sled,
                SledProvisionPolicy::NonProvisionable,
            )
            .await
            .expect("set sled non-provisionable");
        assert_eq!(lookup(rack_id).await, Some(sled_id));

        // Expunged but not yet decommissioned is still commissioned, but not in
        // service.
        datastore
            .sled_set_policy_to_expunged(opctx, &authz_sled)
            .await
            .expect("expunged sled");
        let (_, sled) = LookupPath::new(opctx, datastore)
            .sled_id(sled_id)
            .fetch()
            .await
            .expect("looked up sled");
        assert_eq!(sled.state(), SledState::Active);
        assert_eq!(lookup(rack_id).await, None);

        datastore
            .sled_set_state_to_decommissioned(opctx, &authz_sled)
            .await
            .expect("decommissioned sled");
        assert_eq!(lookup(rack_id).await, None);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn upsert_sled_updates_hardware() {
        let logctx = dev::test_setup_log("upsert_sled_updates_hardware");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut sled_update = test_new_sled_update();
        let observed_sled =
            sled_upsert_expect_written(datastore, sled_update.clone()).await;

        assert_eq!(observed_sled.reservoir_size, sled_update.reservoir_size);

        // Modify the reservoir size
        const MIB: u64 = 1024 * 1024;

        sled_update.reservoir_size = ByteCount::from(
            external::ByteCount::try_from(
                sled_update.reservoir_size.0.to_bytes() + MIB,
            )
            .unwrap(),
        );

        // Fail the update, since the generation number didn't change.
        sled_upsert_expect_filtered(opctx, datastore, sled_update.clone())
            .await;

        // Bump the generation number so the next insert succeeds.
        sled_update.sled_agent_gen = sled_update.sled_agent_gen.next();

        // Test that upserting the sled propagates those changes to the DB.
        let observed_sled =
            sled_upsert_expect_written(datastore, sled_update.clone()).await;
        assert_eq!(observed_sled.reservoir_size, sled_update.reservoir_size);

        // Now reset the generation to a lower value and try again.
        // This should fail.
        let current_gen = sled_update.sled_agent_gen;
        sled_update.sled_agent_gen = SledRegistrationGeneration::new();
        sled_upsert_expect_filtered(opctx, datastore, sled_update.clone())
            .await;

        // Now bump the generation from the saved `current_gen`
        // Change the reservoir value again. This should succeed.
        sled_update.reservoir_size = ByteCount::from(
            external::ByteCount::try_from(
                sled_update.reservoir_size.0.to_bytes() + MIB,
            )
            .unwrap(),
        );
        sled_update.sled_agent_gen = current_gen.next();
        // Test that upserting the sled propagates those changes to the DB.
        let observed_sled =
            sled_upsert_expect_written(datastore, sled_update.clone()).await;
        assert_eq!(observed_sled.reservoir_size, sled_update.reservoir_size);
        assert_eq!(
            SledRegistrationGeneration::from(observed_sled.sled_agent_gen),
            sled_update.sled_agent_gen
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn upsert_sled_doesnt_update_decommissioned() {
        let logctx =
            dev::test_setup_log("upsert_sled_doesnt_update_decommissioned");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut sled_update = test_new_sled_update();
        let observed_sled =
            sled_upsert_expect_written(datastore, sled_update.clone()).await;
        assert_eq!(
            observed_sled.usable_hardware_threads,
            sled_update.usable_hardware_threads
        );
        assert_eq!(
            observed_sled.usable_physical_ram,
            sled_update.usable_physical_ram
        );
        assert_eq!(observed_sled.reservoir_size, sled_update.reservoir_size);

        // Set the sled to decommissioned (this is not a legal transition, but
        // we don't care about sled policy in sled_upsert, just the state.)
        sled_set_state(
            &opctx,
            &datastore,
            observed_sled.id(),
            SledState::Decommissioned,
            ValidateTransition::No,
            Expected::Ok(SledState::Active),
        )
        .await
        .unwrap();

        // Modify the sizes of hardware
        sled_update.usable_hardware_threads =
            SqlU32::new(sled_update.usable_hardware_threads.0 + 1);
        const MIB: u64 = 1024 * 1024;
        sled_update.usable_physical_ram = ByteCount::from(
            external::ByteCount::try_from(
                sled_update.usable_physical_ram.0.to_bytes() + MIB,
            )
            .unwrap(),
        );
        sled_update.reservoir_size = ByteCount::from(
            external::ByteCount::try_from(
                sled_update.reservoir_size.0.to_bytes() + MIB,
            )
            .unwrap(),
        );

        // This upsert call is rejected by both the decommissioned and the sled
        // agent generation filters.
        sled_upsert_expect_filtered(opctx, datastore, sled_update.clone())
            .await;

        // This upsert call, even though at a newer generation, is rejected by
        // the decommissioned filter.
        sled_update.sled_agent_gen = sled_update.sled_agent_gen.next();
        sled_upsert_expect_filtered(opctx, datastore, sled_update).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Test that new reservations aren't created on non-provisionable sleds.
    #[tokio::test]
    async fn sled_reservation_create_non_provisionable() {
        let logctx =
            dev::test_setup_log("sled_reservation_create_non_provisionable");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // (Note that all five sleds have their update disposition set to
        // available in the blueprint, so the only thing making a sled
        // ineligible below is its policy and/or state.)
        let (example, blueprint) = example_system_with_resources(&opctx, 5);
        initialize_sled_bp_availability(&datastore, &blueprint).await;
        let [
            non_provisionable_update,
            expunged_update,
            decommissioned_update,
            illegal_decommissioned_update,
            provisionable_update,
        ]: [SledUpdate; 5] = sled_updates_from_system(
            &example.system,
            nexus_test_utils::RACK_UUID,
        )
        .try_into()
        .expect("simulated system has exactly five sleds");

        // Define some sleds that resources cannot be provisioned on.
        let non_provisionable_sled =
            sled_upsert_expect_written(datastore, non_provisionable_update)
                .await;
        let expunged_sled =
            sled_upsert_expect_written(datastore, expunged_update).await;
        let decommissioned_sled =
            sled_upsert_expect_written(datastore, decommissioned_update).await;
        let illegal_decommissioned_sled = sled_upsert_expect_written(
            datastore,
            illegal_decommissioned_update,
        )
        .await;

        let ineligible_sleds = IneligibleSleds {
            non_provisionable: non_provisionable_sled.id(),
            expunged: expunged_sled.id(),
            decommissioned: decommissioned_sled.id(),
            illegal_decommissioned: illegal_decommissioned_sled.id(),
        };
        ineligible_sleds.setup(&opctx, &datastore).await.unwrap();

        // This should be an error since there are no provisionable sleds.
        let resources = db::model::Resources::new(
            1,
            // Just require the bare non-zero amount of RAM.
            ByteCount::try_from(1024).unwrap(),
            ByteCount::try_from(1024).unwrap(),
        );
        let constraints = db::model::SledReservationConstraints::none();
        let error = datastore
            .sled_reservation_create(
                &opctx,
                InstanceUuid::new_v4(),
                PropolisUuid::new_v4(),
                resources.clone(),
                constraints,
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, external::Error::InsufficientCapacity { .. }));

        // Now add a provisionable sled and try again.
        let provisionable_sled =
            sled_upsert_expect_written(datastore, provisionable_update).await;

        // Try a few times to ensure that resources never get allocated to the
        // non-provisionable sled.
        for _ in 0..10 {
            let constraints = db::model::SledReservationConstraints::none();
            let resource = datastore
                .sled_reservation_create(
                    &opctx,
                    InstanceUuid::new_v4(),
                    PropolisUuid::new_v4(),
                    resources.clone(),
                    constraints,
                    SledReservationReason::Start,
                )
                .await
                .unwrap();
            assert_eq!(
                resource.sled_id(),
                provisionable_sled.id(),
                "resource is always allocated to the provisionable sled"
            );

            datastore
                .sled_reservation_delete(&opctx, resource.id.into())
                .await
                .unwrap();
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    fn assert_insufficient_capacity(error: external::Error) {
        match error {
            external::Error::InsufficientCapacity { .. } => (),
            other => panic!("expected InsufficientCapacity, got {other:?}"),
        }
    }

    // Test that reservations are never created on sleds the blueprint hasn't
    // marked available, and that marking a sled available again makes it
    // eligible.
    #[tokio::test]
    async fn sled_reservation_create_bp_unavailable() {
        let logctx =
            dev::test_setup_log("sled_reservation_create_bp_unavailable");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // * Both sleds are active in the sled table.
        // * unavailable_sled is marked evacuating in the blueprint.
        let (example, blueprint) = example_system_with_resources(&opctx, 1);
        let [unavailable_sled]: [Sled; 1] = upsert_sleds_from_system(
            &datastore,
            &example.system,
            nexus_test_utils::RACK_UUID,
        )
        .await
        .try_into()
        .expect("simulated system has exactly one sled");
        let evacuating = child_blueprint(&opctx, &blueprint, |builder| {
            builder
                .sled_set_update_disposition_kind(
                    unavailable_sled.id(),
                    BlueprintSledUpdateDispositionKind::Evacuating {
                        policy: ReconfiguratorDisruptionPolicy::Terminate,
                    },
                )
                .expect("set update disposition of a blueprint sled");
        });
        initialize_sled_bp_availability(&datastore, &evacuating).await;

        // * new_sled is not in any blueprint at all, simulating a
        //   newly added sled before the planner has picked it up.
        let new_sled =
            sled_upsert_expect_written(datastore, test_new_sled_update()).await;

        let resources = small_resource_request();

        // Unconstrained query: no sled is eligible.
        let error = datastore
            .sled_reservation_create(
                &opctx,
                InstanceUuid::new_v4(),
                PropolisUuid::new_v4(),
                resources.clone(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();
        assert_insufficient_capacity(error);

        // A query constrained to unavailable_sled: also not eligible.
        let error = datastore
            .sled_reservation_create(
                &opctx,
                InstanceUuid::new_v4(),
                PropolisUuid::new_v4(),
                resources.clone(),
                db::model::SledReservationConstraintBuilder::new()
                    .must_select_from(&[unavailable_sled.id()])
                    .build(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();
        assert_insufficient_capacity(error);

        // A query constrained to new_sled: still not eligible.
        let error = datastore
            .sled_reservation_create(
                &opctx,
                InstanceUuid::new_v4(),
                PropolisUuid::new_v4(),
                resources.clone(),
                db::model::SledReservationConstraintBuilder::new()
                    .must_select_from(&[new_sled.id()])
                    .build(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();
        assert_insufficient_capacity(error);

        // Simulate a later blueprint, which marks the sled available again.
        // (For testing purposes, we pretend that new_sled has not been
        // picked up by the planner yet.)
        let available_again = child_blueprint(&opctx, &evacuating, |builder| {
            builder
                .sled_set_update_disposition_kind(
                    unavailable_sled.id(),
                    BlueprintSledUpdateDispositionKind::Available,
                )
                .expect("set update disposition of a blueprint sled");
        });
        let writes =
            apply_sled_bp_availability(&datastore, &available_again).await;
        assert_eq!(
            writes,
            [expected_active_write(
                &available_again,
                unavailable_sled.id(),
                SledBpAvailabilityUpsertOutcome::Written,
            )]
            .into_iter()
            .collect::<IdOrdMap<_>>(),
            "newer generation applies to the re-available sled"
        );
        for _ in 0..10 {
            let resource = datastore
                .sled_reservation_create(
                    &opctx,
                    InstanceUuid::new_v4(),
                    PropolisUuid::new_v4(),
                    resources.clone(),
                    db::model::SledReservationConstraints::none(),
                    SledReservationReason::Start,
                )
                .await
                .unwrap();
            assert_eq!(
                resource.sled_id(),
                unavailable_sled.id(),
                "resource is always allocated to the re-available sled"
            );
            datastore
                .sled_reservation_delete(&opctx, resource.id.into())
                .await
                .unwrap();
        }

        // Simulate another blueprint with the new sled now present in it.
        let with_new_sled =
            child_blueprint(&opctx, &available_again, |builder| {
                builder
                    .ensure_sled_exists(
                        new_sled.id(),
                        Ipv6Subnet::new(Ipv6Addr::LOCALHOST),
                        WicketSshAuth::initial(),
                    )
                    .expect("ensured sled");
            });
        let writes =
            apply_sled_bp_availability(&datastore, &with_new_sled).await;
        assert_eq!(
            writes,
            [
                expected_active_write(
                    &with_new_sled,
                    unavailable_sled.id(),
                    SledBpAvailabilityUpsertOutcome::Rejected,
                ),
                expected_active_write(
                    &with_new_sled,
                    new_sled.id(),
                    SledBpAvailabilityUpsertOutcome::Written,
                ),
            ]
            .into_iter()
            .collect::<IdOrdMap<_>>(),
            "only the newly included sled is written"
        );
        let resource = datastore
            .sled_reservation_create(
                &opctx,
                InstanceUuid::new_v4(),
                PropolisUuid::new_v4(),
                resources.clone(),
                db::model::SledReservationConstraintBuilder::new()
                    .must_select_from(&[new_sled.id()])
                    .build(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();
        assert_eq!(resource.sled_id(), new_sled.id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Test possible races in sled availability between the find-targets and
    // insert halves of a reservation.
    //
    // The two parts run outside the context of a transaction, so the overall
    // allocation process must be resilient to concurrent modifications to the
    // database.
    #[tokio::test]
    async fn sled_reservation_insert_bp_unavailable() {
        let logctx =
            dev::test_setup_log("sled_reservation_insert_bp_unavailable");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let (example, blueprint) = example_system_with_resources(&opctx, 2);
        initialize_sled_bp_availability(&datastore, &blueprint).await;
        let [evacuating_sled, other_sled]: [Sled; 2] =
            upsert_sleds_from_system(
                &datastore,
                &example.system,
                nexus_test_utils::RACK_UUID,
            )
            .await
            .try_into()
            .expect("simulated system has exactly two sleds");
        let new_sled =
            sled_upsert_expect_written(datastore, test_new_sled_update()).await;

        // The first half of a reservation: the search sees both sleds present
        // in the blueprint.
        let test_instance = Instance::new();
        let mut found: Vec<SledUuid> = test_instance
            .find_targets(&datastore)
            .await
            .into_iter()
            .map(|target| {
                assert!(
                    target.is_candidate,
                    "sled {} is a candidate",
                    target.sled_id()
                );
                target.sled_id()
            })
            .collect();
        found.sort();
        let mut expected = vec![evacuating_sled.id(), other_sled.id()];
        expected.sort();
        assert_eq!(found, expected, "search finds exactly the available sleds");

        // Now mark one of the sleds as evacuating.
        let evacuating = child_blueprint(&opctx, &blueprint, |builder| {
            builder
                .sled_set_update_disposition_kind(
                    evacuating_sled.id(),
                    BlueprintSledUpdateDispositionKind::Evacuating {
                        policy: ReconfiguratorDisruptionPolicy::Terminate,
                    },
                )
                .expect("set update disposition of a blueprint sled");
        });
        apply_sled_bp_availability(&datastore, &evacuating).await;

        // Now try doing an insert -- this should refuse to allocate on the
        // evacuating sled.
        for sled_id in [evacuating_sled.id(), new_sled.id()] {
            let outcome = test_instance
                .insert_resource(
                    &datastore,
                    PropolisUuid::new_v4(),
                    sled_id,
                    SledReservationReason::Start,
                )
                .await;
            assert_eq!(
                outcome,
                InsertResourceOutcome::Rejected {
                    sentinel: SLED_BP_AVAILABLE_SENTINEL
                },
                "insert on sled {sled_id} is rejected for blueprint availability"
            );
        }

        // But the still-available sled still accepts the reservation.
        let outcome = test_instance
            .insert_resource(
                &datastore,
                PropolisUuid::new_v4(),
                other_sled.id(),
                SledReservationReason::Start,
            )
            .await;
        assert_eq!(outcome, InsertResourceOutcome::Inserted);

        // Do another find_targets -- this now agrees with the insert.
        let found: Vec<SledUuid> = Instance::new()
            .find_targets(&datastore)
            .await
            .into_iter()
            .map(|target| target.sled_id())
            .collect();
        assert_eq!(found, [other_sled.id()]);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Utilities to help with Affinity Testing

    // Create a resource request that will entirely fill a sled.
    fn large_resource_request() -> db::model::Resources {
        // example_system_with_resources also uses test_sled_resources, so this
        // will entirely fill those simulated sleds.
        let sled_resources = test_sled_resources();
        db::model::Resources::new(
            sled_resources.usable_hardware_threads,
            sled_resources.usable_physical_ram.into(),
            sled_resources.reservoir_size.into(),
        )
    }

    // This short-circuits some of the logic and checks we normally have when
    // creating affinity groups, but makes testing easier.
    async fn add_instance_to_anti_affinity_group(
        datastore: &DataStore,
        group_id: AntiAffinityGroupUuid,
        instance_id: InstanceUuid,
    ) {
        use db::model::AntiAffinityGroupInstanceMembership;
        use nexus_db_schema::schema::anti_affinity_group_instance_membership::dsl as membership_dsl;

        diesel::insert_into(
            membership_dsl::anti_affinity_group_instance_membership,
        )
        .values(AntiAffinityGroupInstanceMembership::new(group_id, instance_id))
        .on_conflict((membership_dsl::group_id, membership_dsl::instance_id))
        .do_nothing()
        .execute_async(&*datastore.pool_connection_for_tests().await.unwrap())
        .await
        .unwrap();
    }

    // This short-circuits some of the logic and checks we normally have when
    // creating affinity groups, but makes testing easier.
    async fn add_instance_to_affinity_group(
        datastore: &DataStore,
        group_id: AffinityGroupUuid,
        instance_id: InstanceUuid,
    ) {
        use db::model::AffinityGroupInstanceMembership;
        use nexus_db_schema::schema::affinity_group_instance_membership::dsl as membership_dsl;

        diesel::insert_into(membership_dsl::affinity_group_instance_membership)
            .values(AffinityGroupInstanceMembership::new(group_id, instance_id))
            .on_conflict((
                membership_dsl::group_id,
                membership_dsl::instance_id,
            ))
            .do_nothing()
            .execute_async(
                &*datastore.pool_connection_for_tests().await.unwrap(),
            )
            .await
            .unwrap();
    }

    fn example_system_with_resources(
        opctx: &OpContext,
        nsleds: usize,
    ) -> (ExampleSystem, Blueprint) {
        ExampleSystemBuilder::new(&opctx.log, "sled_reservation_tests")
            .nsleds(nsleds)
            .sled_resources(test_sled_resources())
            .build()
    }

    fn expected_active_write(
        blueprint: &Blueprint,
        sled_id: SledUuid,
        outcome: SledBpAvailabilityUpsertOutcome,
    ) -> SledBpAvailabilityWrite {
        let config = blueprint
            .sleds
            .get(&sled_id)
            .unwrap_or_else(|| panic!("sled {sled_id} is in the blueprint"));
        match SledBlueprintAvailabilityInput::from_blueprint(sled_id, config)
            .state
        {
            SledBpAvailabilityState::Active {
                availability,
                update_disposition_generation,
            } => SledBpAvailabilityWrite {
                sled_id,
                outcome: SledBpAvailabilityWriteOutcome::Active {
                    availability,
                    update_disposition_generation,
                    outcome,
                },
            },
            SledBpAvailabilityState::Decommissioned => {
                panic!("sled {sled_id} is active in the blueprint")
            }
        }
    }

    // Build a child of the parent blueprint with the given edits (standing in
    // for a planning run).
    fn child_blueprint(
        opctx: &OpContext,
        parent: &Blueprint,
        edit: impl FnOnce(&mut BlueprintBuilder<'_>),
    ) -> Blueprint {
        let mut builder = BlueprintBuilder::new_based_on(
            &opctx.log,
            parent,
            ReflectsCollection::Indeterminate,
            "sled_reservation_tests",
            PlannerRng::from_entropy(),
        )
        .expect("created BlueprintBuilder from parent blueprint");
        edit(&mut builder);
        builder.build(BlueprintSource::Test)
    }

    async fn create_sleds(
        opctx: &OpContext,
        datastore: &DataStore,
        count: usize,
    ) -> Vec<Sled> {
        let (example, blueprint) = example_system_with_resources(opctx, count);
        initialize_sled_bp_availability(datastore, &blueprint).await;
        upsert_sleds_from_system(
            datastore,
            &example.system,
            nexus_test_utils::RACK_UUID,
        )
        .await
    }

    type GroupName = &'static str;

    #[derive(Copy, Clone, Debug)]
    enum Affinity {
        Positive,
        Negative,
    }

    struct Group {
        affinity: Affinity,
        name: GroupName,
        policy: affinity::AffinityPolicy,
    }

    impl Group {
        async fn create(
            &self,
            opctx: &OpContext,
            datastore: &DataStore,
            authz_project: &authz::Project,
        ) -> Uuid {
            match self.affinity {
                Affinity::Positive => create_affinity_group(
                    &opctx,
                    &datastore,
                    &authz_project,
                    self.name,
                    self.policy,
                )
                .await
                .id(),
                Affinity::Negative => create_anti_affinity_group(
                    &opctx,
                    &datastore,
                    &authz_project,
                    self.name,
                    self.policy,
                )
                .await
                .id(),
            }
        }
    }

    struct AllGroups {
        id_by_name: HashMap<&'static str, (Affinity, Uuid)>,
    }

    impl AllGroups {
        async fn create(
            opctx: &OpContext,
            datastore: &DataStore,
            authz_project: &authz::Project,
            groups: &[Group],
        ) -> AllGroups {
            let mut id_by_name = HashMap::new();

            for group in groups {
                id_by_name.insert(
                    group.name,
                    (
                        group.affinity,
                        group.create(&opctx, &datastore, &authz_project).await,
                    ),
                );
            }

            Self { id_by_name }
        }
    }

    struct Instance {
        id: InstanceUuid,
        groups: Vec<GroupName>,
        force_onto_sled: Option<SledUuid>,
        avoid_sleds: Vec<SledUuid>,
        resources: db::model::Resources,
        cpu_platform: Option<db::model::InstanceCpuPlatform>,
        reservation_reason: SledReservationReason,
    }

    /// The result of [`Instance::insert_resource`].
    #[derive(Debug, PartialEq, Eq)]
    enum InsertResourceOutcome {
        /// The resource was successfully inserted.
        Inserted,

        /// The insert query was rejected.
        Rejected {
            /// The sentinel value raised by the database.
            ///
            /// Compare against the sentinels defined in
            /// [`crate::db::queries::sled_reservation`].
            sentinel: &'static str,
        },
    }

    impl Instance {
        fn new() -> Self {
            Self::new_with_id(InstanceUuid::new_v4())
        }

        fn new_with_id(id: InstanceUuid) -> Self {
            Self {
                id,
                groups: vec![],
                force_onto_sled: None,
                avoid_sleds: vec![],
                resources: small_resource_request(),
                cpu_platform: None,
                reservation_reason: SledReservationReason::Start,
            }
        }

        fn from_local_storage_test_instance(
            local_storage_test_instance: &LocalStorageTestInstance,
        ) -> Self {
            Self {
                id: local_storage_test_instance.id,
                groups: vec![],
                force_onto_sled: None,
                avoid_sleds: vec![],
                resources: db::model::Resources::new(
                    local_storage_test_instance.ncpus.into(),
                    local_storage_test_instance.memory.into(),
                    local_storage_test_instance.memory.into(),
                ),
                cpu_platform: None,
                reservation_reason: SledReservationReason::Start,
            }
        }

        fn resources(&self) -> db::model::Resources {
            self.resources.clone()
        }

        // This is the first half of creating a sled reservation.
        // It can be called during tests trying to invoke contention manually.
        async fn find_targets(
            &self,
            datastore: &DataStore,
        ) -> Vec<SledFindTargetsRow> {
            assert!(self.force_onto_sled.is_none());
            assert!(self.avoid_sleds.is_empty());

            let families =
                self.cpu_platform.map(|p| p.compatible_sled_cpu_families());

            sled_find_targets_query(self.id, &self.resources, families)
                .get_results_async::<SledFindTargetsRow>(
                    &*datastore.pool_connection_for_tests().await.unwrap(),
                )
                .await
                .unwrap()
        }

        // This is the second half of creating a sled reservation.
        // It can be called during tests trying to invoke contention manually.
        async fn insert_resource(
            &self,
            datastore: &DataStore,
            propolis_id: PropolisUuid,
            sled_id: SledUuid,
            reservation_reason: SledReservationReason,
        ) -> InsertResourceOutcome {
            assert!(self.force_onto_sled.is_none());
            assert!(self.avoid_sleds.is_empty());

            let resource = SledResourceVmm::new(
                propolis_id,
                self.id,
                sled_id,
                self.resources.clone(),
                reservation_reason.into(),
            );

            let conn = datastore.pool_connection_for_tests().await.unwrap();

            match sled_insert_resource_query(
                &resource,
                &LocalStorageAllocationRequired::No,
            )
            .execute_async(&*conn)
            .await
            {
                // Without local storage allocations, we should never get Ok(0)
                // back.
                Ok(0) => panic!(
                    "insert query inserted no rows without raising a sentinel"
                ),
                Ok(_) => InsertResourceOutcome::Inserted,
                Err(e) => {
                    match matches_sentinel(&e, &SLED_INSERT_QUERY_SENTINELS) {
                        Some(sentinel) => {
                            InsertResourceOutcome::Rejected { sentinel }
                        }
                        None => panic!("{e}"),
                    }
                }
            }
        }

        fn use_many_resources(mut self) -> Self {
            self.resources = large_resource_request();
            self
        }

        // Adds this instance to a group. Can be called multiple times.
        fn group(mut self, group: GroupName) -> Self {
            self.groups.push(group);
            self
        }

        // Force this instance to be placed on a specific sled
        fn sled(mut self, sled: SledUuid) -> Self {
            self.force_onto_sled = Some(sled);
            self
        }

        // Forbid this instance from being placed on a specific sled. Can be
        // called multiple times.
        fn avoid_sled(mut self, sled: SledUuid) -> Self {
            self.avoid_sleds.push(sled);
            self
        }

        // Set the reason for this instance's reservation (defaults to `Start`).
        fn reservation_reason(mut self, reason: SledReservationReason) -> Self {
            self.reservation_reason = reason;
            self
        }

        async fn add_to_groups_and_reserve(
            &self,
            opctx: &OpContext,
            datastore: &DataStore,
            all_groups: &AllGroups,
        ) -> Result<db::model::SledResourceVmm, SledReservationTransactionError>
        {
            self.add_to_groups(&datastore, &all_groups).await;
            create_instance_reservation(&datastore, &opctx, self).await
        }

        async fn add_to_groups(
            &self,
            datastore: &DataStore,
            all_groups: &AllGroups,
        ) {
            for our_group_name in &self.groups {
                let (affinity, group_id) =
                    all_groups.id_by_name.get(our_group_name).unwrap_or_else(
                        || panic!("Group not found: {our_group_name}"),
                    );
                match *affinity {
                    Affinity::Positive => {
                        add_instance_to_affinity_group(
                            &datastore,
                            AffinityGroupUuid::from_untyped_uuid(*group_id),
                            self.id,
                        )
                        .await
                    }
                    Affinity::Negative => {
                        add_instance_to_anti_affinity_group(
                            &datastore,
                            AntiAffinityGroupUuid::from_untyped_uuid(*group_id),
                            self.id,
                        )
                        .await
                    }
                }
            }
        }
    }

    async fn create_instance_reservation(
        db: &DataStore,
        opctx: &OpContext,
        instance: &Instance,
    ) -> Result<db::model::SledResourceVmm, SledReservationTransactionError>
    {
        // Avoid specific sleds, if requested
        let constraints = db::model::SledReservationConstraintBuilder::new()
            .must_not_select_from(&instance.avoid_sleds);

        // Pick a specific sled, if requested
        let constraints = if let Some(sled_target) = instance.force_onto_sled {
            constraints.must_select_from(&[sled_target])
        } else {
            constraints
        };

        // We're accessing the inner implementation to get a more detailed
        // view of the error code.
        let result = db
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources.clone(),
                constraints.build(),
                instance.reservation_reason.clone(),
                &mut StdRng::from_os_rng(),
            )
            .await?;

        if let Some(sled_target) = instance.force_onto_sled {
            assert_eq!(SledUuid::from(result.sled_id), sled_target);
        }
        assert!(
            !instance.avoid_sleds.contains(&SledUuid::from(result.sled_id)),
            "reservation landed on a sled it was told to avoid"
        );

        Ok(result)
    }

    // Anti-Affinity, Policy = Fail
    // No sleds available => Insufficient Capacity Error
    #[tokio::test]
    async fn anti_affinity_policy_fail_no_capacity() {
        let logctx =
            dev::test_setup_log("anti_affinity_policy_fail_no_capacity");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Negative,
            name: "anti-affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [
            Instance::new().group("anti-affinity").sled(sleds[0].id()),
            Instance::new().group("anti-affinity").sled(sleds[1].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance = Instance::new().group("anti-affinity");
        let err = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect_err("Should have failed to place instance");

        let SledReservationTransactionError::Reservation(
            SledReservationError::NotFound,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Anti-Affinity, Policy = Fail
    // We should reliably pick a sled not occupied by another instance
    #[tokio::test]
    async fn anti_affinity_policy_fail() {
        let logctx = dev::test_setup_log("anti_affinity_policy_fail");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 3;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Negative,
            name: "anti-affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [
            Instance::new().group("anti-affinity").sled(sleds[0].id()),
            Instance::new().group("anti-affinity").sled(sleds[1].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance = Instance::new().group("anti-affinity");
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have succeeded allocation");
        assert_eq!(resource.sled_id(), sleds[2].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Anti-Affinity, Policy = Allow
    //
    // Create two sleds, put instances on each belonging to an anti-affinity
    // group.  We can continue to add instances belonging to that anti-affinity
    // group, because it has "AffinityPolicy::Allow".
    #[tokio::test]
    async fn anti_affinity_policy_allow() {
        let logctx = dev::test_setup_log("anti_affinity_policy_allow");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Negative,
            name: "anti-affinity",
            policy: affinity::AffinityPolicy::Allow,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [
            Instance::new().group("anti-affinity").sled(sleds[0].id()),
            Instance::new().group("anti-affinity").sled(sleds[1].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance = Instance::new().group("anti-affinity");
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have succeeded allocation");
        assert!(
            [sleds[0].id(), sleds[1].id()].contains(&resource.sled_id()),
            "Should have been provisioned to one of the two viable sleds"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Affinity, Policy = Fail
    //
    // Placement of instances with positive affinity will share a sled.
    #[tokio::test]
    async fn affinity_policy_fail() {
        let logctx = dev::test_setup_log("affinity_policy_fail");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Positive,
            name: "affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [Instance::new().group("affinity").sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance = Instance::new().group("affinity");
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have placed instance");
        assert_eq!(resource.sled_id(), sleds[0].id());

        let another_test_instance = Instance::new().group("affinity");
        let resource = another_test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have placed instance (again)");
        assert_eq!(resource.sled_id(), sleds[0].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Affinity, Policy = Fail, with too many constraints.
    #[tokio::test]
    async fn affinity_policy_fail_too_many_constraints() {
        let logctx =
            dev::test_setup_log("affinity_policy_fail_too_many_constraints");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 3;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [
            Group {
                affinity: Affinity::Positive,
                name: "affinity1",
                policy: affinity::AffinityPolicy::Fail,
            },
            Group {
                affinity: Affinity::Positive,
                name: "affinity2",
                policy: affinity::AffinityPolicy::Fail,
            },
        ];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;

        // We are constrained so that an instance belonging to both groups must
        // be placed on both sled 0 and sled 1. This cannot be satisfied, and it
        // returns an error.
        let instances = [
            Instance::new().group("affinity1").sled(sleds[0].id()),
            Instance::new().group("affinity2").sled(sleds[1].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().group("affinity1").group("affinity2");
        let err = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect_err("Should have failed to place instance");

        let SledReservationTransactionError::Reservation(
            SledReservationError::TooManyAffinityConstraints,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Affinity, Policy = Fail forces "no space" early
    //
    // Placement of instances with positive affinity with "policy = Fail"
    // will always be forced to share a sled, even if there are other options.
    #[tokio::test]
    async fn affinity_policy_fail_no_capacity() {
        let logctx = dev::test_setup_log("affinity_policy_fail_no_capacity");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Positive,
            name: "affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [Instance::new()
            .use_many_resources()
            .group("affinity")
            .sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().use_many_resources().group("affinity");
        let err = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect_err("Should have failed to place instance");
        let SledReservationTransactionError::Reservation(
            SledReservationError::RequiredAffinitySledNotValid,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Affinity, Policy = Allow lets us use other sleds
    //
    // This is similar to "affinity_policy_fail_no_capacity", but by
    // using "Policy = Allow" instead of "Policy = Fail", we are able to pick
    // a different sled for the reservation.
    #[tokio::test]
    async fn affinity_policy_allow_picks_different_sled() {
        let logctx =
            dev::test_setup_log("affinity_policy_allow_picks_different_sled");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Positive,
            name: "affinity",
            policy: affinity::AffinityPolicy::Allow,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [Instance::new()
            .use_many_resources()
            .group("affinity")
            .sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().use_many_resources().group("affinity");
        let reservation = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have made reservation");
        assert_eq!(reservation.sled_id(), sleds[1].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Anti-Affinity, Policy = Fail + Affinity, Policy = Fail
    //
    // These constraints are contradictory - we're asking the allocator
    // to colocate and NOT colocate our new instance with existing ones, which
    // should not be satisfiable.
    #[tokio::test]
    async fn affinity_and_anti_affinity_policy_fail() {
        let logctx =
            dev::test_setup_log("affinity_and_anti_affinity_policy_fail");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [
            Group {
                affinity: Affinity::Negative,
                name: "anti-affinity",
                policy: affinity::AffinityPolicy::Fail,
            },
            Group {
                affinity: Affinity::Positive,
                name: "affinity",
                policy: affinity::AffinityPolicy::Fail,
            },
        ];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [Instance::new()
            .group("anti-affinity")
            .group("affinity")
            .sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().group("anti-affinity").group("affinity");
        let err = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect_err("Contradictory constraints should not be satisfiable");
        let SledReservationTransactionError::Reservation(
            SledReservationError::ConflictingAntiAndAffinityConstraints,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Anti-Affinity, Policy = Allow + Affinity, Policy = Allow
    //
    // These constraints are contradictory, but since they encode
    // "preferences" rather than "rules", they cancel out.
    #[tokio::test]
    async fn affinity_and_anti_affinity_policy_allow() {
        let logctx =
            dev::test_setup_log("affinity_and_anti_affinity_policy_allow");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [
            Group {
                affinity: Affinity::Negative,
                name: "anti-affinity",
                policy: affinity::AffinityPolicy::Allow,
            },
            Group {
                affinity: Affinity::Positive,
                name: "affinity",
                policy: affinity::AffinityPolicy::Allow,
            },
        ];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [
            Instance::new()
                .group("anti-affinity")
                .group("affinity")
                .sled(sleds[0].id()),
            Instance::new()
                .group("anti-affinity")
                .group("affinity")
                .sled(sleds[1].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().group("anti-affinity").group("affinity");
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have succeeded allocation");
        assert!(
            [sleds[0].id(), sleds[1].id()].contains(&resource.sled_id()),
            "Should have been provisioned to one of the two viable sleds"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn anti_affinity_multi_group() {
        let logctx = dev::test_setup_log("anti_affinity_multi_group");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 4;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [
            Group {
                affinity: Affinity::Negative,
                name: "strict-anti-affinity",
                policy: affinity::AffinityPolicy::Fail,
            },
            Group {
                affinity: Affinity::Negative,
                name: "anti-affinity",
                policy: affinity::AffinityPolicy::Allow,
            },
            Group {
                affinity: Affinity::Positive,
                name: "affinity",
                policy: affinity::AffinityPolicy::Allow,
            },
        ];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;

        // Sleds 0 and 1 contain the "strict-anti-affinity" group instances,
        // and won't be used.
        //
        // Sled 3 has an "anti-affinity" group instance, and also won't be used.
        //
        // This only leaves sled 2.
        let instances = [
            Instance::new()
                .group("strict-anti-affinity")
                .group("affinity")
                .sled(sleds[0].id()),
            Instance::new().group("strict-anti-affinity").sled(sleds[1].id()),
            Instance::new().group("anti-affinity").sled(sleds[3].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance = Instance::new()
            .group("strict-anti-affinity")
            .group("anti-affinity")
            .group("affinity");
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have succeeded allocation");

        assert_eq!(resource.sled_id(), sleds[2].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn affinity_multi_group() {
        let logctx = dev::test_setup_log("affinity_multi_group");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 4;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [
            Group {
                affinity: Affinity::Positive,
                name: "affinity",
                policy: affinity::AffinityPolicy::Allow,
            },
            Group {
                affinity: Affinity::Negative,
                name: "anti-affinity",
                policy: affinity::AffinityPolicy::Allow,
            },
        ];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;

        // Sled 0 contains an affinity group, but it's large enough to make it
        // non-viable for future allocations.
        //
        // Sled 1 contains an affinity and anti-affinity group, so they cancel
        // out.  This gives it "no priority".
        //
        // Sled 2 contains nothing. It's a viable target, neither preferred nor
        // unpreferred.
        //
        // Sled 3 contains an affinity group, which is prioritized.
        let instances = [
            Instance::new()
                .group("affinity")
                .use_many_resources()
                .sled(sleds[0].id()),
            Instance::new()
                .group("affinity")
                .group("anti-affinity")
                .sled(sleds[1].id()),
            Instance::new().group("affinity").sled(sleds[3].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().group("affinity").group("anti-affinity");
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have succeeded allocation");

        assert_eq!(resource.sled_id(), sleds[3].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn affinity_ignored_from_other_groups() {
        let logctx = dev::test_setup_log("affinity_ignored_from_other_groups");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 3;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [
            Group {
                affinity: Affinity::Positive,
                name: "affinity1",
                policy: affinity::AffinityPolicy::Fail,
            },
            Group {
                affinity: Affinity::Positive,
                name: "affinity2",
                policy: affinity::AffinityPolicy::Fail,
            },
        ];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;

        // Only "sleds[1]" has space. We ignore the affinity policy because
        // our new instance won't belong to either group.
        let instances = [
            Instance::new()
                .group("affinity1")
                .use_many_resources()
                .sled(sleds[0].id()),
            Instance::new()
                .group("affinity2")
                .use_many_resources()
                .sled(sleds[2].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance = Instance::new();
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have succeeded allocation");

        assert_eq!(resource.sled_id(), sleds[1].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn anti_affinity_ignored_from_other_groups() {
        let logctx =
            dev::test_setup_log("anti_affinity_ignored_from_other_groups");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 3;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [
            Group {
                affinity: Affinity::Negative,
                name: "anti-affinity1",
                policy: affinity::AffinityPolicy::Fail,
            },
            Group {
                affinity: Affinity::Negative,
                name: "anti-affinity2",
                policy: affinity::AffinityPolicy::Fail,
            },
        ];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;

        // Only "sleds[2]" has space, even though it also contains an
        // anti-affinity group.  However, if we don't belong to this group, we
        // won't care.

        let instances = [
            Instance::new().group("anti-affinity1").sled(sleds[0].id()),
            Instance::new().use_many_resources().sled(sleds[1].id()),
            Instance::new().group("anti-affinity2").sled(sleds[2].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance = Instance::new().group("anti-affinity1");
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have succeeded allocation");

        assert_eq!(resource.sled_id(), sleds[2].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // "must not select from" constraint: avoided sleds are never chosen, and
    // avoiding every sled yields an insufficient-capacity error.
    #[tokio::test]
    async fn must_not_select_from_excludes_sled() {
        let logctx = dev::test_setup_log("must_not_select_from_excludes_sled");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (_authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let test_instance = Instance::new().avoid_sled(sleds[0].id());
        let resource =
            create_instance_reservation(&datastore, &opctx, &test_instance)
                .await
                .expect("Should have placed instance");
        assert_eq!(resource.sled_id(), sleds[1].id());

        let test_instance =
            Instance::new().avoid_sled(sleds[0].id()).avoid_sled(sleds[1].id());
        let err =
            create_instance_reservation(&datastore, &opctx, &test_instance)
                .await
                .expect_err("Should have failed to place instance");
        let SledReservationTransactionError::Reservation(
            SledReservationError::NotFound,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // "must not select from" takes precedence over "must select from" when a
    // sled appears in both sets.
    #[tokio::test]
    async fn must_not_select_from_overrides_must_select_from() {
        let logctx = dev::test_setup_log(
            "must_not_select_from_overrides_must_select_from",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (_authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let test_instance =
            Instance::new().sled(sleds[0].id()).avoid_sled(sleds[0].id());
        let err =
            create_instance_reservation(&datastore, &opctx, &test_instance)
                .await
                .expect_err("Should have failed to place instance");
        let SledReservationTransactionError::Reservation(
            SledReservationError::NotFound,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Affinity, Policy = Fail, combined with "must not select from".
    #[tokio::test]
    async fn must_not_select_from_affinity_policy_fail() {
        let logctx =
            dev::test_setup_log("must_not_select_from_affinity_policy_fail");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Positive,
            name: "affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [Instance::new().group("affinity").sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().group("affinity").avoid_sled(sleds[0].id());
        let err = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect_err("Should have failed to place instance");
        let SledReservationTransactionError::Reservation(
            SledReservationError::RequiredAffinitySledNotValid,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Affinity, Policy = Allow, combined with "must not select from"
    #[tokio::test]
    async fn must_not_select_from_affinity_policy_allow() {
        let logctx =
            dev::test_setup_log("must_not_select_from_affinity_policy_allow");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Positive,
            name: "affinity",
            policy: affinity::AffinityPolicy::Allow,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [Instance::new().group("affinity").sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        let test_instance =
            Instance::new().group("affinity").avoid_sled(sleds[0].id());
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have placed instance");
        assert_eq!(resource.sled_id(), sleds[1].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Anti-Affinity, Policy = Fail, combined with "must not select from".
    #[tokio::test]
    async fn must_not_select_from_anti_affinity_policy_fail() {
        let logctx = dev::test_setup_log(
            "must_not_select_from_anti_affinity_policy_fail",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 3;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let groups = [Group {
            affinity: Affinity::Negative,
            name: "anti-affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances =
            [Instance::new().group("anti-affinity").sled(sleds[1].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        // sleds[1] is banned by anti-affinity; avoiding sleds[0] and sleds[2]
        // leaves nothing.
        let test_instance = Instance::new()
            .group("anti-affinity")
            .avoid_sled(sleds[0].id())
            .avoid_sled(sleds[2].id());
        let err = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect_err("Should have failed to place instance");
        let SledReservationTransactionError::Reservation(
            SledReservationError::NotFound,
        ) = err
        else {
            panic!("Unexpected error: {err:?}");
        };

        // Avoiding only sleds[0] leaves sleds[2].
        let test_instance =
            Instance::new().group("anti-affinity").avoid_sled(sleds[0].id());
        let resource = test_instance
            .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
            .await
            .expect("Should have placed instance");
        assert_eq!(resource.sled_id(), sleds[2].id());

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Test the typical behavior of a "must not select from" constraint; i.e.,
    // that we're trying to autoselect a destination sled for VMM migration (and
    // that auto selection "must not select from" the sled where the VMM is
    // currently placed).
    //
    // We should successfully find an alternative sled, and both the source and
    // destination reservations should exist with their expected
    // `SledReservationReason`s.
    #[tokio::test]
    async fn must_not_select_from_migration_target_reservation() {
        let logctx = dev::test_setup_log(
            "must_not_select_from_migration_target_reservation",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (_authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 2;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let instance_id = InstanceUuid::new_v4();
        let start_instance = Instance::new_with_id(instance_id);
        let start_resource =
            create_instance_reservation(&datastore, &opctx, &start_instance)
                .await
                .expect("Should have placed instance");
        let src_sled_id = start_resource.sled_id();
        let expected_dst_sled_id = sleds
            .iter()
            .map(|s| s.id())
            .find(|id| *id != src_sled_id)
            .expect("two sleds exist");

        let migrate_instance = Instance::new_with_id(instance_id)
            .reservation_reason(SledReservationReason::MigrationTarget)
            .avoid_sled(src_sled_id);
        let target_resource =
            create_instance_reservation(&datastore, &opctx, &migrate_instance)
                .await
                .expect("Should have placed migration target");
        assert_eq!(target_resource.sled_id(), expected_dst_sled_id);
        assert_ne!(target_resource.id(), start_resource.id());

        // Both reservations exist for this instance.
        {
            use nexus_db_schema::schema::sled_resource_vmm::dsl;
            let conn = datastore.pool_connection_for_tests().await.unwrap();
            let rows = dsl::sled_resource_vmm
                .filter(dsl::instance_id.eq(to_db_typed_uuid(instance_id)))
                .select(SledResourceVmm::as_select())
                .get_results_async(&*conn)
                .await
                .unwrap();
            assert_eq!(rows.len(), 2, "unexpected rows: {rows:?}");
            let states: Vec<_> = rows.iter().map(|r| r.state).collect();
            assert!(
                states.contains(&SledResourceVmmState::Active),
                "unexpected rows: {rows:?}"
            );
            assert!(
                states.contains(&SledResourceVmmState::Target),
                "unexpected rows: {rows:?}"
            );
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Test that concurrent provisioning of an affinity group can cause
    // the INSERT of a sled_resource_vmm to fail.
    #[tokio::test]
    async fn sled_reservation_concurrent_affinity_requirement() {
        let logctx = dev::test_setup_log(
            "sled_reservation_concurrent_affinity_requirement",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 4;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let test_instance = Instance::new().group("affinity");

        // We manually call the first half of sled reservation: finding targets.
        //
        // All sleds should be available.
        let possible_sleds = test_instance.find_targets(&datastore).await;
        assert_eq!(possible_sleds.len(), SLED_COUNT);
        assert!(possible_sleds.iter().all(|sled| sled.is_candidate));
        assert!(
            possible_sleds.iter().all(|sled| sled.affinity_policy.is_none())
        );
        assert!(
            possible_sleds
                .iter()
                .all(|sled| sled.anti_affinity_policy.is_none())
        );

        // Concurrently create an instance on sleds[0].
        let groups = [Group {
            affinity: Affinity::Positive,
            name: "affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [Instance::new().group("affinity").sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        // Put the instance-under-test in the "affinity" group.
        test_instance.add_to_groups(&datastore, &all_groups).await;

        // Now if we try to find targets again, the result will change.
        let possible_sleds = test_instance.find_targets(&datastore).await;
        assert_eq!(possible_sleds.len(), SLED_COUNT);
        assert!(possible_sleds.iter().all(|sled| sled.is_candidate));
        assert!(
            possible_sleds
                .iter()
                .all(|sled| sled.anti_affinity_policy.is_none())
        );
        let affine_sled = possible_sleds
            .iter()
            .find(|sled| sled.sled_id() == sleds[0].id())
            .unwrap();
        assert!(matches!(
            affine_sled.affinity_policy.expect("Sled 0 should be affine"),
            AffinityPolicy::Fail
        ));

        // Inserting onto sleds[1..3] should fail -- the affinity requirement
        // should bind us to sleds[0].
        for i in 1..=3 {
            assert_eq!(
                test_instance
                    .insert_resource(
                        &datastore,
                        PropolisUuid::new_v4(),
                        sleds[i].id(),
                        SledReservationReason::Start,
                    )
                    .await,
                InsertResourceOutcome::Rejected {
                    sentinel: REQUIRED_SLEDS_SENTINEL
                },
                "Shouldn't have been able to insert into sled {i}"
            )
        }

        // Inserting into sleds[0] should succeed
        assert_eq!(
            test_instance
                .insert_resource(
                    &datastore,
                    PropolisUuid::new_v4(),
                    sleds[0].id(),
                    SledReservationReason::Start,
                )
                .await,
            InsertResourceOutcome::Inserted,
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Test that concurrent provisioning of an anti-affinity group can cause
    // the INSERT of a sled_resource_vmm to fail.
    #[tokio::test]
    async fn sled_reservation_concurrent_anti_affinity_requirement() {
        let logctx = dev::test_setup_log(
            "sled_reservation_concurrent_anti_affinity_requirement",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 4;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let test_instance = Instance::new().group("anti-affinity");

        // We manually call the first half of sled reservation: finding targets.
        //
        // All sleds should be available.
        let possible_sleds = test_instance.find_targets(&datastore).await;
        assert_eq!(possible_sleds.len(), SLED_COUNT);
        assert!(possible_sleds.iter().all(|sled| sled.is_candidate));
        assert!(
            possible_sleds.iter().all(|sled| sled.affinity_policy.is_none())
        );
        assert!(
            possible_sleds
                .iter()
                .all(|sled| sled.anti_affinity_policy.is_none())
        );

        // Concurrently create an instance on sleds[0].
        let groups = [Group {
            affinity: Affinity::Negative,
            name: "anti-affinity",
            policy: affinity::AffinityPolicy::Fail,
        }];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances =
            [Instance::new().group("anti-affinity").sled(sleds[0].id())];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        // Put the instance-under-test in the "anti-affinity" group.
        test_instance.add_to_groups(&datastore, &all_groups).await;

        // Now if we try to find targets again, the result will change.
        let possible_sleds = test_instance.find_targets(&datastore).await;
        assert_eq!(possible_sleds.len(), SLED_COUNT);
        assert!(possible_sleds.iter().all(|sled| sled.is_candidate));
        assert!(
            possible_sleds.iter().all(|sled| sled.affinity_policy.is_none())
        );
        let anti_affine_sled = possible_sleds
            .iter()
            .find(|sled| sled.sled_id() == sleds[0].id())
            .unwrap();
        assert!(matches!(
            anti_affine_sled
                .anti_affinity_policy
                .expect("Sled 0 should be anti-affine"),
            AffinityPolicy::Fail
        ));

        // Inserting onto sleds[0] should fail -- the anti-affinity requirement
        // should prevent us from inserting there.
        assert_eq!(
            test_instance
                .insert_resource(
                    &datastore,
                    PropolisUuid::new_v4(),
                    sleds[0].id(),
                    SledReservationReason::Start,
                )
                .await,
            InsertResourceOutcome::Rejected { sentinel: BANNED_SLEDS_SENTINEL },
            "Shouldn't have been able to insert into sleds[0]"
        );

        // Inserting into sleds[1] should succeed
        assert_eq!(
            test_instance
                .insert_resource(
                    &datastore,
                    PropolisUuid::new_v4(),
                    sleds[1].id(),
                    SledReservationReason::Start,
                )
                .await,
            InsertResourceOutcome::Inserted,
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn sled_reservation_concurrent_space_requirement() {
        let logctx = dev::test_setup_log(
            "sled_reservation_concurrent_space_requirement",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        const SLED_COUNT: usize = 4;
        let sleds = create_sleds(&opctx, &datastore, SLED_COUNT).await;

        let test_instance = Instance::new().use_many_resources();

        // We manually call the first half of sled reservation: finding targets.
        //
        // All sleds should be available.
        let possible_sleds = test_instance.find_targets(&datastore).await;
        assert_eq!(possible_sleds.len(), SLED_COUNT);
        assert!(possible_sleds.iter().all(|sled| sled.is_candidate));
        assert!(
            possible_sleds.iter().all(|sled| sled.affinity_policy.is_none())
        );
        assert!(
            possible_sleds
                .iter()
                .all(|sled| sled.anti_affinity_policy.is_none())
        );

        // Concurrently create large instances on sleds 0, 2, 3.
        let groups = [];
        let all_groups =
            AllGroups::create(&opctx, &datastore, &authz_project, &groups)
                .await;
        let instances = [
            Instance::new().use_many_resources().sled(sleds[0].id()),
            Instance::new().use_many_resources().sled(sleds[2].id()),
            Instance::new().use_many_resources().sled(sleds[3].id()),
        ];
        for instance in instances {
            instance
                .add_to_groups_and_reserve(&opctx, &datastore, &all_groups)
                .await
                .expect("Failed to set up instances");
        }

        // Now if we try to find targets again, the result will change.
        let possible_sleds = test_instance.find_targets(&datastore).await;
        assert_eq!(possible_sleds.len(), 1);
        assert!(possible_sleds[0].affinity_policy.is_none());
        assert!(possible_sleds[0].anti_affinity_policy.is_none());
        assert!(possible_sleds[0].is_candidate);
        assert_eq!(possible_sleds[0].sled_id(), sleds[1].id());

        // Inserting onto sleds[0, 2, 3] should fail - there shouldn't
        // be enough space on these sleds.
        for i in [0, 2, 3] {
            assert_eq!(
                test_instance
                    .insert_resource(
                        &datastore,
                        PropolisUuid::new_v4(),
                        sleds[i].id(),
                        SledReservationReason::Start,
                    )
                    .await,
                InsertResourceOutcome::Rejected {
                    sentinel: SLED_HAS_SPACE_SENTINEL
                },
                "Shouldn't have been able to insert into sleds[{i}]"
            );
        }

        // Inserting into sleds[1] should succeed
        assert_eq!(
            test_instance
                .insert_resource(
                    &datastore,
                    PropolisUuid::new_v4(),
                    sleds[1].id(),
                    SledReservationReason::Start,
                )
                .await,
            InsertResourceOutcome::Inserted,
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn sled_reservation_cpu_constraints() {
        let logctx = dev::test_setup_log("sled_reservation_cpu_constraints");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());
        let (_authz_project, _project) =
            create_project(&opctx, &datastore, "project").await;

        let families = [
            SledCpuFamily::AmdMilan,
            SledCpuFamily::AmdMilan,
            SledCpuFamily::AmdTurin,
            SledCpuFamily::AmdTurin,
        ];
        let mut builder =
            ExampleSystemBuilder::new(&opctx.log, "sled_reservation_tests")
                .nsleds(families.len());
        for (index, family) in families.into_iter().enumerate() {
            builder = builder
                .with_sled_resources(
                    index,
                    SimulatedSledResources {
                        cpu_family: family,
                        ..test_sled_resources()
                    },
                )
                .expect("sled index is in range");
        }
        let (example, blueprint) = builder.build();
        initialize_sled_bp_availability(&datastore, &blueprint).await;
        upsert_sleds_from_system(
            &datastore,
            &example.system,
            nexus_test_utils::RACK_UUID,
        )
        .await;

        let mut test_instance = Instance::new();
        for platform in [None, Some(InstanceCpuPlatform::AmdMilan)] {
            test_instance.cpu_platform = platform;
            let possible_sleds = test_instance.find_targets(&datastore).await;
            assert_eq!(possible_sleds.len(), 4);
        }

        test_instance.cpu_platform = Some(InstanceCpuPlatform::AmdTurin);
        let possible_sleds = test_instance.find_targets(&datastore).await;
        assert_eq!(possible_sleds.len(), 2);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    async fn lookup_physical_disk(
        datastore: &DataStore,
        id: PhysicalDiskUuid,
    ) -> PhysicalDisk {
        use nexus_db_schema::schema::physical_disk::dsl;
        dsl::physical_disk
            .filter(dsl::id.eq(to_db_typed_uuid(id)))
            .filter(dsl::time_deleted.is_null())
            .select(PhysicalDisk::as_select())
            .get_result_async(
                &*datastore
                    .pool_connection_for_tests()
                    .await
                    .expect("No connection"),
            )
            .await
            .expect("Failed to lookup physical disk")
    }

    #[tokio::test]
    async fn test_sled_expungement_also_expunges_disks() {
        let logctx =
            dev::test_setup_log("test_sled_expungement_also_expunges_disks");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Set up a sled to test against.
        let sled =
            sled_upsert_expect_written(datastore, test_new_sled_update()).await;
        let sled_id = sled.id();

        // Add a couple disks to this sled.
        //
        // (Note: This isn't really enough DB fakery to actually provision e.g.
        // Crucible regions, but it creates enough of a control plane object to
        // be associated with the Sled by UUID)
        let disk1 = PhysicalDisk::from_parts(
            PhysicalDiskUuid::new_v4(),
            "vendor1".to_string(),
            "serial1".to_string(),
            "model1".to_string(),
            PhysicalDiskKind::U2,
            sled_id,
        );
        let disk2 = PhysicalDisk::from_parts(
            PhysicalDiskUuid::new_v4(),
            "vendor2".to_string(),
            "serial2".to_string(),
            "model2".to_string(),
            PhysicalDiskKind::U2,
            sled_id,
        );

        datastore
            .physical_disk_insert(&opctx, disk1.clone())
            .await
            .expect("Failed to upsert physical disk");
        datastore
            .physical_disk_insert(&opctx, disk2.clone())
            .await
            .expect("Failed to upsert physical disk");

        // Confirm the disks are "in-service".
        //
        // We verify this state because it should be changing below.
        assert_eq!(
            PhysicalDiskPolicy::InService,
            lookup_physical_disk(&datastore, disk1.id()).await.disk_policy
        );
        assert_eq!(
            PhysicalDiskPolicy::InService,
            lookup_physical_disk(&datastore, disk2.id()).await.disk_policy
        );

        // Expunge the sled. As a part of this process, the query should UPDATE
        // the physical_disk table.
        sled_set_policy(
            &opctx,
            &datastore,
            sled_id,
            SledPolicy::Expunged,
            ValidateTransition::Yes,
            Expected::Ok(SledPolicy::provisionable()),
        )
        .await
        .expect("Could not expunge sled");

        // Observe that the disk policy is now expunged
        assert_eq!(
            PhysicalDiskPolicy::Expunged,
            lookup_physical_disk(&datastore, disk1.id()).await.disk_policy
        );
        assert_eq!(
            PhysicalDiskPolicy::Expunged,
            lookup_physical_disk(&datastore, disk2.id()).await.disk_policy
        );

        // We can now decommission the sled, which should also decommission the
        // disks.
        sled_set_state(
            &opctx,
            &datastore,
            sled_id,
            SledState::Decommissioned,
            ValidateTransition::Yes,
            Expected::Ok(SledState::Active),
        )
        .await
        .expect("decommissioned sled");

        // Observe that the disk state is now decommissioned
        assert_eq!(
            PhysicalDiskState::Decommissioned,
            lookup_physical_disk(&datastore, disk1.id()).await.disk_state
        );
        assert_eq!(
            PhysicalDiskState::Decommissioned,
            lookup_physical_disk(&datastore, disk2.id()).await.disk_state
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_sled_transitions() {
        // Test valid and invalid state and policy transitions.
        let logctx = dev::test_setup_log("test_sled_transitions");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // This test generates all possible sets of transitions. Below, we list
        // the before and after predicates for valid transitions.
        //
        // While it's possible to derive the list of valid transitions from the
        // [`Transition::valid_old_policies`] and
        // [`Transition::valid_old_states`] methods, we list them here
        // explicitly since tests are really about writing things down twice.
        let valid_transitions = [
            (
                // In-service and active sleds can be marked as expunged.
                Before::new(
                    predicate::in_iter(
                        SledFilter::InService.all_matching_policies(),
                    ),
                    predicate::eq(SledState::Active),
                ),
                SledTransition::Policy(SledPolicy::Expunged),
            ),
            (
                // The provision policy of in-service sleds can be changed, or
                // kept the same (1 of 2).
                Before::new(
                    predicate::in_iter(
                        SledFilter::InService.all_matching_policies(),
                    ),
                    predicate::eq(SledState::Active),
                ),
                SledTransition::Policy(SledPolicy::InService {
                    provision_policy: SledProvisionPolicy::Provisionable,
                }),
            ),
            (
                // (2 of 2)
                Before::new(
                    predicate::in_iter(
                        SledFilter::InService.all_matching_policies(),
                    ),
                    predicate::eq(SledState::Active),
                ),
                SledTransition::Policy(SledPolicy::InService {
                    provision_policy: SledProvisionPolicy::NonProvisionable,
                }),
            ),
            (
                // Active sleds can be marked as active, regardless of their
                // policy.
                Before::new(
                    predicate::always(),
                    predicate::eq(SledState::Active),
                ),
                SledTransition::State(SledState::Active),
            ),
            (
                // Expunged sleds can be marked as decommissioned.
                Before::new(
                    predicate::eq(SledPolicy::Expunged),
                    predicate::eq(SledState::Active),
                ),
                SledTransition::State(SledState::Decommissioned),
            ),
            (
                // Expunged sleds can always be marked as expunged again, as
                // long as they aren't already decommissioned (we do not allow
                // any transitions once a sled is decommissioned).
                Before::new(
                    predicate::eq(SledPolicy::Expunged),
                    predicate::ne(SledState::Decommissioned),
                ),
                SledTransition::Policy(SledPolicy::Expunged),
            ),
            (
                // Decommissioned sleds can always be marked as decommissioned
                // again, as long as their policy is decommissionable.
                Before::new(
                    predicate::in_iter(SledPolicy::all_decommissionable()),
                    predicate::eq(SledState::Decommissioned),
                ),
                SledTransition::State(SledState::Decommissioned),
            ),
        ];

        // Generate all possible transitions.
        let all_transitions = SledPolicy::iter()
            .cartesian_product(SledState::iter())
            .cartesian_product(SledTransition::iter())
            .enumerate();

        // Set up a sled to test against.
        let sled =
            sled_upsert_expect_written(datastore, test_new_sled_update()).await;
        let sled_id = sled.id();

        for (i, ((policy, state), after)) in all_transitions {
            test_sled_state_transitions_once(
                &opctx,
                &datastore,
                sled_id,
                policy,
                state,
                after,
                &valid_transitions,
            )
            .await
            .with_context(|| {
                format!(
                    "failed on transition {i} (policy: {policy}, \
                        state: {state:?}, after: {after:?})",
                )
            })
            .unwrap();
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    async fn test_sled_state_transitions_once(
        opctx: &OpContext,
        datastore: &DataStore,
        sled_id: SledUuid,
        before_policy: SledPolicy,
        before_state: SledState,
        after: SledTransition,
        valid_transitions: &[(Before, SledTransition)],
    ) -> Result<()> {
        // Is this a valid transition?
        let is_valid = valid_transitions.iter().any(
            |(Before(valid_policy, valid_state), valid_after)| {
                valid_policy.eval(&before_policy)
                    && valid_state.eval(&before_state)
                    && valid_after == &after
            },
        );

        // Set the sled to the initial policy and state, ignoring state
        // transition errors (this is just to set up the initial state).
        sled_set_policy(
            opctx,
            datastore,
            sled_id,
            before_policy,
            ValidateTransition::No,
            Expected::Ignore,
        )
        .await?;

        sled_set_state(
            opctx,
            datastore,
            sled_id,
            before_state,
            ValidateTransition::No,
            Expected::Ignore,
        )
        .await?;

        // Now perform the transition to the new policy or state.
        match after {
            SledTransition::Policy(new_policy) => {
                let expected = if is_valid {
                    Expected::Ok(before_policy)
                } else {
                    Expected::Invalid
                };

                sled_set_policy(
                    opctx,
                    datastore,
                    sled_id,
                    new_policy,
                    ValidateTransition::Yes,
                    expected,
                )
                .await?;
            }
            SledTransition::State(new_state) => {
                let expected = if is_valid {
                    Expected::Ok(before_state)
                } else {
                    Expected::Invalid
                };

                sled_set_state(
                    opctx,
                    datastore,
                    sled_id,
                    new_state,
                    ValidateTransition::Yes,
                    expected,
                )
                .await?;
            }
        }

        Ok(())
    }

    // ---
    // Helper methods
    // ---

    pub(crate) fn test_new_sled_update() -> SledUpdate {
        SledUpdateBuilder::new().rack_id(nexus_test_utils::RACK_UUID).build()
    }

    /// Initial state for state transitions.
    #[derive(Debug)]
    struct Before(BoxPredicate<SledPolicy>, BoxPredicate<SledState>);

    impl Before {
        fn new<P, S>(policy: P, state: S) -> Self
        where
            P: Predicate<SledPolicy> + Send + Sync + 'static,
            S: Predicate<SledState> + Send + Sync + 'static,
        {
            Before(policy.boxed(), state.boxed())
        }
    }

    /// Tests listing large numbers of sleds via the batched interface
    #[tokio::test]
    async fn sled_list_batch() {
        let logctx = dev::test_setup_log("sled_list_batch");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let size = usize::try_from(2 * SQL_BATCH_SIZE.get()).unwrap();
        let mut new_sleds = Vec::with_capacity(size);
        new_sleds.resize_with(size, test_new_sled_update);
        let mut expected_ids: Vec<_> =
            new_sleds.iter().map(|s| s.id()).collect();
        expected_ids.sort();

        // This is essentially the same as `sled_upsert()`.  But since we know
        // none of these exist already, we can just insert them.  And that means
        // we can do them all in one SQL statement.  This is considerably
        // faster.
        let values_to_insert: Vec<_> =
            new_sleds.into_iter().map(|s| s.into_insertable()).collect();
        let ninserted = {
            use nexus_db_schema::schema::sled::dsl;
            diesel::insert_into(dsl::sled)
                .values(values_to_insert)
                .execute_async(
                    &*datastore
                        .pool_connection_for_tests()
                        .await
                        .expect("failed to get connection"),
                )
                .await
                .expect("failed to insert sled")
        };
        assert_eq!(ninserted, size);

        let sleds = datastore
            .sled_list_all_batched(&opctx, SledFilter::Commissioned)
            .await
            .expect("failed to list all sleds");

        // We don't need to sort these ids because the sleds are enumerated in
        // id order.
        let found_ids: Vec<_> = sleds.into_iter().map(|s| s.id()).collect();
        assert_eq!(expected_ids, found_ids);
        assert_eq!(found_ids.len(), size);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // local storage allocation tests

    struct LocalStorageTest {
        sleds: Vec<LocalStorageTestSled>,
        affinity_groups: Vec<LocalStorageAffinityGroup>,
        anti_affinity_groups: Vec<LocalStorageAntiAffinityGroup>,
        instances: Vec<LocalStorageTestInstance>,
    }

    struct LocalStorageTestSled {
        sled_id: SledUuid,
        sled_serial: String,
        u2s: Vec<LocalStorageTestSledU2>,
    }

    struct LocalStorageTestSledU2 {
        physical_disk_id: PhysicalDiskUuid,
        physical_disk_serial: String,

        zpool_id: ZpoolUuid,
        control_plane_storage_buffer: external::ByteCount,

        inventory_total_size: external::ByteCount,

        crucible_dataset_id: DatasetUuid,
        crucible_dataset_addr: SocketAddrV6,

        local_storage_unencrypted_dataset_id: DatasetUuid,
    }

    struct LocalStorageAffinityGroup {
        id: AffinityGroupUuid,
        name: String,
        policy: affinity::AffinityPolicy,
        failure_domain: affinity::FailureDomain,
    }

    struct LocalStorageAntiAffinityGroup {
        id: AntiAffinityGroupUuid,
        name: String,
        policy: affinity::AffinityPolicy,
        failure_domain: affinity::FailureDomain,
    }

    struct LocalStorageTestInstance {
        id: InstanceUuid,
        name: String,
        ncpus: u16,
        memory: external::ByteCount,
        affinity: Option<(Affinity, usize)>,
        disks: Vec<LocalStorageTestInstanceDisk>,
    }

    struct LocalStorageTestInstanceDisk {
        id: Uuid,
        name: external::Name,
        size: external::ByteCount,
    }

    async fn setup_local_storage_allocation_test(
        opctx: &OpContext,
        datastore: &DataStore,
        config: &LocalStorageTest,
    ) {
        // Ordinarily we would use ExampleSystem to build a blueprint, but do it
        // blueprint manually here because the test config in this file sets up
        // a number of things not currently modeled by that.
        //
        // TODO: port this over to ExampleSystem.
        let empty = BlueprintBuilder::build_empty("local storage tests");
        let mut builder = BlueprintBuilder::new_based_on(
            &opctx.log,
            &empty,
            ReflectsCollection::Indeterminate,
            "local storage tests",
            PlannerRng::from_entropy(),
        )
        .expect("created BlueprintBuilder from empty blueprint");
        for sled_config in &config.sleds {
            builder
                .ensure_sled_exists(
                    sled_config.sled_id,
                    Ipv6Subnet::new(Ipv6Addr::LOCALHOST),
                    WicketSshAuth::initial(),
                )
                .expect("ensured sled");
        }
        let blueprint = builder.build(BlueprintSource::Test);
        initialize_sled_bp_availability(datastore, &blueprint).await;

        for sled_config in &config.sleds {
            let sled = SledUpdate::new(
                sled_config.sled_id,
                "[::1]:0".parse().unwrap(),
                0,
                db::model::SledBaseboard {
                    serial_number: sled_config.sled_serial.clone(),
                    part_number: "test-pn".to_string(),
                    revision: 0,
                },
                db::model::SledSystemHardware {
                    is_scrimlet: false,
                    usable_hardware_threads: 128,
                    usable_physical_ram: (64 << 30).try_into().unwrap(),
                    reservoir_size: (56 << 30).try_into().unwrap(),
                    cpu_family: db::model::SledCpuFamily::AmdMilan,
                },
                RackUuid::new_v4(),
                SledRegistrationGeneration::new(),
            );

            sled_upsert_expect_written(datastore, sled).await;

            for u2 in &sled_config.u2s {
                let physical_disk = db::model::PhysicalDisk::from_parts(
                    u2.physical_disk_id,
                    String::from("vendor"),
                    u2.physical_disk_serial.clone(),
                    String::from("model"),
                    db::model::PhysicalDiskKind::U2,
                    sled_config.sled_id,
                );

                datastore
                    .physical_disk_insert(opctx, physical_disk)
                    .await
                    .unwrap();

                let zpool = Zpool::new(
                    u2.zpool_id,
                    sled_config.sled_id,
                    u2.physical_disk_id,
                    u2.control_plane_storage_buffer.into(),
                );

                datastore
                    .zpool_insert(opctx, zpool)
                    .await
                    .expect("failed to upsert zpool");

                add_inventory_row_for_zpool(
                    datastore,
                    u2.zpool_id,
                    sled_config.sled_id,
                    u2.inventory_total_size.into(),
                    ZpoolHealth::Online,
                )
                .await;

                add_crucible_dataset(
                    datastore,
                    u2.crucible_dataset_id,
                    u2.zpool_id,
                    u2.crucible_dataset_addr,
                )
                .await;

                add_local_storage_unencrypted_dataset(
                    opctx,
                    datastore,
                    u2.local_storage_unencrypted_dataset_id,
                    u2.zpool_id,
                )
                .await;
            }
        }

        let (authz_project, _project) =
            create_project(opctx, datastore, "project").await;

        for group in &config.affinity_groups {
            datastore
                .affinity_group_create(
                    &opctx,
                    &authz_project,
                    db::model::AffinityGroup {
                        identity: db::model::AffinityGroupIdentity::new(
                            group.id.into_untyped_uuid(),
                            external::IdentityMetadataCreateParams {
                                name: group.name.parse().unwrap(),
                                description: String::from("desc"),
                            },
                        ),
                        project_id: authz_project.id().into(),
                        policy: group.policy.into(),
                        failure_domain: group.failure_domain.into(),
                    },
                )
                .await
                .unwrap();
        }

        for group in &config.anti_affinity_groups {
            datastore
                .anti_affinity_group_create(
                    &opctx,
                    &authz_project,
                    db::model::AntiAffinityGroup {
                        identity: db::model::AntiAffinityGroupIdentity::new(
                            group.id.into_untyped_uuid(),
                            external::IdentityMetadataCreateParams {
                                name: group.name.parse().unwrap(),
                                description: String::from("desc"),
                            },
                        ),
                        project_id: authz_project.id().into(),
                        policy: group.policy.into(),
                        failure_domain: group.failure_domain.into(),
                    },
                )
                .await
                .unwrap();
        }

        for instance in &config.instances {
            let authz_instance = create_test_instance(
                datastore,
                opctx,
                &authz_project,
                instance.id,
                &instance.name.as_str(),
                instance.ncpus,
                instance.memory,
            )
            .await;

            if let Some((affinity, index)) = &instance.affinity {
                match affinity {
                    Affinity::Positive => {
                        let group = &config.affinity_groups[*index];
                        add_instance_to_affinity_group(
                            &datastore,
                            group.id,
                            instance.id,
                        )
                        .await;
                    }

                    Affinity::Negative => {
                        let group = &config.anti_affinity_groups[*index];
                        add_instance_to_anti_affinity_group(
                            &datastore,
                            group.id,
                            instance.id,
                        )
                        .await;
                    }
                }
            }

            for d in &instance.disks {
                let params = disk::DiskCreate {
                    identity: external::IdentityMetadataCreateParams {
                        name: d.name.clone(),
                        description: String::from("desc"),
                    },

                    disk_backend: disk::DiskBackend::Local {},

                    size: d.size,
                };

                datastore
                    .project_create_disk(
                        &opctx,
                        &authz_project,
                        db::datastore::Disk::LocalStorage(
                            db::datastore::LocalStorageDisk::new(
                                db::model::Disk::new(
                                    d.id,
                                    authz_project.id(),
                                    &params,
                                    db::model::BlockSize::AdvancedFormat,
                                    db::model::DiskRuntimeState::new(),
                                    db::model::DiskType::LocalStorage,
                                ),
                                db::model::DiskTypeLocalStorage::new(
                                    d.id, d.size,
                                )
                                .unwrap(),
                            ),
                        ),
                    )
                    .await
                    .unwrap();

                let (.., authz_disk) = LookupPath::new(&opctx, datastore)
                    .disk_id(d.id)
                    .lookup_for(authz::Action::Read)
                    .await
                    .unwrap();

                datastore
                    .instance_attach_disk(
                        &opctx,
                        &authz_instance,
                        &authz_disk,
                        MAX_DISKS_PER_INSTANCE,
                    )
                    .await
                    .unwrap();
            }
        }
    }

    async fn add_inventory_row_for_zpool(
        datastore: &DataStore,
        zpool_id: ZpoolUuid,
        sled_id: SledUuid,
        total_size: ByteCount,
        health: ZpoolHealth,
    ) {
        use nexus_db_schema::schema::inv_zpool::dsl;

        let inv_collection_id = CollectionUuid::new_v4();
        let time_collected = Utc::now();
        let inv_pool = nexus_db_model::InvZpool {
            inv_collection_id: inv_collection_id.into(),
            time_collected,
            id: zpool_id.into(),
            sled_id: to_db_typed_uuid(sled_id),
            total_size,
            health: health.into(),
        };

        diesel::insert_into(dsl::inv_zpool)
            .values(inv_pool)
            .execute_async(
                &*datastore.pool_connection_for_tests().await.unwrap(),
            )
            .await
            .unwrap();
    }

    async fn add_crucible_dataset(
        datastore: &DataStore,
        dataset_id: DatasetUuid,
        pool_id: ZpoolUuid,
        addr: SocketAddrV6,
    ) -> DatasetUuid {
        let dataset =
            db::model::CrucibleDataset::new(dataset_id, pool_id, addr);

        datastore.crucible_dataset_upsert(dataset).await.unwrap();

        dataset_id
    }

    async fn set_crucible_dataset_size_used(
        datastore: &DataStore,
        crucible_dataset_id: DatasetUuid,
        size_used: ByteCount,
    ) {
        use nexus_db_schema::schema::crucible_dataset::dsl;

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        diesel::update(dsl::crucible_dataset)
            .filter(dsl::id.eq(to_db_typed_uuid(crucible_dataset_id)))
            .set(dsl::size_used.eq(size_used))
            .execute_async(&*conn)
            .await
            .unwrap();
    }

    async fn add_local_storage_unencrypted_dataset(
        opctx: &OpContext,
        datastore: &DataStore,
        dataset_id: DatasetUuid,
        pool_id: ZpoolUuid,
    ) -> DatasetUuid {
        let dataset = db::model::RendezvousLocalStorageUnencryptedDataset::new(
            dataset_id,
            pool_id,
            BlueprintUuid::new_v4(),
        );

        datastore
            .local_storage_unencrypted_dataset_insert_if_not_exists(
                opctx, dataset,
            )
            .await
            .unwrap();

        dataset_id
    }

    async fn set_local_storage_unencrypted_dataset_no_provision(
        datastore: &DataStore,
        local_storage_unencrypted_dataset_id: DatasetUuid,
    ) {
        use nexus_db_schema::schema::rendezvous_local_storage_unencrypted_dataset::dsl;

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        diesel::update(dsl::rendezvous_local_storage_unencrypted_dataset)
            .filter(
                dsl::id
                    .eq(to_db_typed_uuid(local_storage_unencrypted_dataset_id)),
            )
            .set(dsl::no_provision.eq(true))
            .execute_async(&*conn)
            .await
            .unwrap();
    }

    async fn set_local_storage_unencrypted_dataset_tombstoned(
        datastore: &DataStore,
        local_storage_unencrypted_dataset_id: DatasetUuid,
    ) {
        use nexus_db_schema::schema::rendezvous_local_storage_unencrypted_dataset::dsl;

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        diesel::update(dsl::rendezvous_local_storage_unencrypted_dataset)
            .filter(
                dsl::id
                    .eq(to_db_typed_uuid(local_storage_unencrypted_dataset_id)),
            )
            .set((
                dsl::time_tombstoned.eq(Utc::now()),
                dsl::blueprint_id_when_tombstoned.eq(Uuid::new_v4()),
            ))
            .execute_async(&*conn)
            .await
            .unwrap();
    }

    async fn set_local_storage_unencrypted_allocation(
        datastore: &DataStore,
        disk_id: Uuid,
        local_storage_unencrypted_dataset_id: DatasetUuid,
        pool_id: ExternalZpoolUuid,
        sled_id: SledUuid,
        dataset_size: ByteCount,
    ) {
        let allocation_id = DatasetUuid::new_v4();

        let allocation =
            db::model::LocalStorageUnencryptedDatasetAllocation::new_for_tests_only(
                allocation_id,
                Utc::now(),
                local_storage_unencrypted_dataset_id,
                pool_id,
                sled_id,
                dataset_size,
            );

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        {
            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;
            diesel::insert_into(
                dsl::local_storage_unencrypted_dataset_allocation,
            )
            .values(allocation)
            .execute_async(&*conn)
            .await
            .unwrap();
        }

        {
            use nexus_db_schema::schema::disk_type_local_storage::dsl;

            let rows_updated = diesel::update(dsl::disk_type_local_storage)
                .filter(dsl::disk_id.eq(disk_id))
                .set(
                    dsl::local_storage_unencrypted_dataset_allocation_id
                        .eq(to_db_typed_uuid(allocation_id)),
                )
                .execute_async(&*conn)
                .await
                .unwrap();

            assert_eq!(rows_updated, 1);
        }

        // Make sure the accounting is correct

        {
            use nexus_db_schema::schema::rendezvous_local_storage_unencrypted_dataset::dsl;

            let rows_updated = diesel::update(
                dsl::rendezvous_local_storage_unencrypted_dataset,
            )
            .filter(dsl::pool_id.eq(to_db_typed_uuid(pool_id)))
            .filter(dsl::time_tombstoned.is_null())
            .set(dsl::size_used.eq(dsl::size_used + i64::from(dataset_size)))
            .execute_async(&*conn)
            .await
            .unwrap();

            assert_eq!(rows_updated, 1);
        }
    }

    async fn set_sled_expunged(
        datastore: &DataStore,
        opctx: &OpContext,
        sled_id: SledUuid,
    ) {
        let (.., authz_sled) = LookupPath::new(opctx, datastore)
            .sled_id(sled_id)
            .lookup_for(authz::Action::Modify)
            .await
            .expect("sled must exist");

        datastore
            .sled_set_policy_to_expunged(opctx, &authz_sled)
            .await
            .unwrap();
    }

    async fn set_disk_expunged(
        datastore: &DataStore,
        opctx: &OpContext,
        physical_disk_id: PhysicalDiskUuid,
    ) {
        let conn = datastore.pool_connection_authorized(opctx).await.unwrap();

        use nexus_db_schema::schema::physical_disk::dsl;

        diesel::update(dsl::physical_disk)
            .filter(dsl::id.eq(to_db_typed_uuid(physical_disk_id)))
            .set(dsl::disk_policy.eq(PhysicalDiskPolicy::Expunged))
            .execute_async(&*conn)
            .await
            .unwrap();
    }

    async fn create_test_instance(
        datastore: &DataStore,
        opctx: &OpContext,
        authz_project: &authz::Project,
        instance_id: InstanceUuid,
        name: &str,
        ncpus: u16,
        memory: external::ByteCount,
    ) -> authz::Instance {
        datastore
            .project_create_instance(
                &opctx,
                &authz_project,
                db::model::Instance::new(
                    instance_id,
                    authz_project.id(),
                    &instance::InstanceCreate {
                        identity: external::IdentityMetadataCreateParams {
                            name: name.parse().unwrap(),
                            description: "It's an instance".into(),
                        },
                        ncpus: instance::InstanceCpuCount(ncpus),
                        memory,
                        hostname: "myhostname".try_into().unwrap(),
                        user_data: Vec::new(),
                        network_interfaces:
                            instance::InstanceNetworkInterfaceAttachment::None,
                        external_ips: Vec::new(),
                        disks: Vec::new(),
                        boot_disk: None,
                        cpu_platform: None,
                        ssh_public_keys: None,
                        start: false,
                        auto_restart_policy: Default::default(),
                        anti_affinity_groups: Vec::new(),
                        multicast_groups: Vec::new(),
                        enable_jumbo_frames: false,
                        stop_timeout_seconds: Default::default(),
                    },
                ),
            )
            .await
            .expect("instance must be created successfully");

        let (.., authz_instance) = LookupPath::new(&opctx, datastore)
            .instance_id(instance_id.into_untyped_uuid())
            .lookup_for(authz::Action::Modify)
            .await
            .expect("instance must exist");

        authz_instance
    }

    /// Validate that each local storage allocation maps back to a row in
    /// `disk_type_local_storage`.
    async fn validate_no_orphaned_allocation_records(datastore: &DataStore) {
        let disks: Vec<_> = {
            use nexus_db_schema::schema::disk_type_local_storage::dsl;
            // Allow `transaction_async`; this is a test, and does not need to retry
            #[allow(clippy::disallowed_methods)]
            datastore
                .pool_connection_for_tests()
                .await
                .unwrap()
                .transaction_async(async move |conn| {
                    conn.batch_execute_async(ALLOW_FULL_TABLE_SCAN_SQL)
                        .await
                        .unwrap();

                    dsl::disk_type_local_storage
                        .select(db::model::DiskTypeLocalStorage::as_select())
                        .load_async(&conn)
                        .await
                })
                .await
                .unwrap()
        };

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let allocation_records: Vec<_> = {
            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        for allocation_record in &allocation_records {
            assert!(disks.iter().any(|disk| {
                disk.local_storage_unencrypted_dataset_allocation_id()
                    == Some(allocation_record.id())
            }));
        }
    }

    /// Validate that each local storage allocation maps back to an un-deleted
    /// local storage disk.
    async fn validate_no_zombie_allocation_records(datastore: &DataStore) {
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Allow `transaction_async`; this is a test, and does not need to retry
        #[allow(clippy::disallowed_methods)]
        let disks_with_zombie_allocations: Vec<Uuid> =
            conn.transaction_async(async move |conn| {
                conn.batch_execute_async(ALLOW_FULL_TABLE_SCAN_SQL).await?;

                use nexus_db_schema::schema::disk::dsl;
                use nexus_db_schema::schema::disk_type_local_storage::dsl as dtls_dsl;
                use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl as lsuda_dsl;

                dsl::disk
                    .inner_join(dtls_dsl::disk_type_local_storage.on(
                        dsl::id.eq(dtls_dsl::disk_id)
                    ))
                    .inner_join(lsuda_dsl::local_storage_unencrypted_dataset_allocation.on(
                        dtls_dsl::local_storage_unencrypted_dataset_allocation_id
                            .eq(lsuda_dsl::id.nullable())
                    ))
                    .filter(lsuda_dsl::time_deleted.is_null())
                    .filter(dsl::time_deleted.is_not_null())
                    .select(dsl::id)
                    .load_async(&conn)
                    .await
            })
            .await
            .unwrap();

        let empty: Vec<Uuid> = vec![];

        assert_eq!(disks_with_zombie_allocations, empty);
    }

    /// Validate each rendezvous dataset's size_used column
    async fn validate_computed_size_used(datastore: &DataStore) {
        let conn = datastore.pool_connection_for_tests().await.unwrap();

        let rendezvous_datasets: Vec<_> = {
            use nexus_db_schema::schema::rendezvous_local_storage_unencrypted_dataset::dsl;

            dsl::rendezvous_local_storage_unencrypted_dataset
                .filter(dsl::time_tombstoned.is_null())
                .select(db::model::RendezvousLocalStorageUnencryptedDataset::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        let allocation_records: Vec<_> = {
            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        for rendezvous_dataset in &rendezvous_datasets {
            let expected_size: i64 = allocation_records
                .iter()
                .filter(|allocation_record| {
                    allocation_record.pool_id().into_untyped_uuid()
                        == rendezvous_dataset.pool_id().into_untyped_uuid()
                })
                .map(|allocation_record| {
                    i64::from(allocation_record.dataset_size)
                })
                .sum();

            assert_eq!(rendezvous_dataset.size_used, expected_size);
        }
    }

    async fn validate_local_storage_allocations(datastore: &DataStore) {
        validate_no_orphaned_allocation_records(datastore).await;
        validate_no_zombie_allocation_records(datastore).await;
        validate_computed_size_used(datastore).await;
    }

    #[tokio::test]
    async fn local_storage_allocation() {
        let logctx = dev::test_setup_log("local_storage_allocation");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with one U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: String::from("phys0"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                        .parse()
                        .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                }],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with one local storage disk
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from("local".to_string())
                        .unwrap(),
                    size: external::ByteCount::from_gibibytes_u32(512),
                }],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        // make sure that insertion works
        let vmm = datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that an existing allocation restricts where a VMM can be
    #[tokio::test]
    async fn local_storage_allocation_existing_allocation() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_existing_allocation");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // Two sleds, each with one U2
            sleds: vec![
                LocalStorageTestSled {
                    sled_id: SledUuid::new_v4(),
                    sled_serial: String::from("sled_0"),
                    u2s: vec![LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    }],
                },
                LocalStorageTestSled {
                    sled_id: SledUuid::new_v4(),
                    sled_serial: String::from("sled_1"),
                    u2s: vec![LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:201::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    }],
                },
            ],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with one local storage disk
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from("local".to_string())
                        .unwrap(),
                    size: external::ByteCount::from_gibibytes_u32(512),
                }],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // Add an allocation for this disk to the first sled's zpool
        set_local_storage_unencrypted_allocation(
            datastore,
            config.instances[0].disks[0].id,
            config.sleds[0].u2s[0].local_storage_unencrypted_dataset_id,
            ExternalZpoolUuid::from_untyped_uuid(
                config.sleds[0].u2s[0].zpool_id.into_untyped_uuid(),
            ),
            config.sleds[0].sled_id,
            external::ByteCount::from_gibibytes_u32(512 + 10).into(),
        )
        .await;

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 2);

        // insertion should succeed but never be on the second sled
        let vmm = datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that `no_provision` on the local storage dataset is respected
    #[tokio::test]
    async fn local_storage_allocation_fail_no_provision() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_fail_no_provision");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with one U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: String::from("phys0"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                        .parse()
                        .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                }],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with one local storage disk
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from("local".to_string())
                        .unwrap(),
                    size: external::ByteCount::from_gibibytes_u32(512),
                }],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        set_local_storage_unencrypted_dataset_no_provision(
            datastore,
            config.sleds[0].u2s[0].local_storage_unencrypted_dataset_id,
        )
        .await;

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        // make sure that insertion fails
        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that local storage allocation does not run the zpool out of space
    #[tokio::test]
    async fn local_storage_allocation_fail_no_space() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_fail_no_space");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with one U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: String::from("phys0"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                        .parse()
                        .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                }],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with one local storage disk
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from("local".to_string())
                        .unwrap(),
                    size: external::ByteCount::from_gibibytes_u32(512),
                }],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // The zpool size is 1 TiB, and the control plane buffer is 250 GiB. If
        // we set a crucible dataset size_used of 300 GiB, then ensure a 512 GiB
        // allocation won't work.

        set_crucible_dataset_size_used(
            datastore,
            config.sleds[0].u2s[0].crucible_dataset_id,
            external::ByteCount::from_gibibytes_u32(300).into(),
        )
        .await;

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        // make sure that insertion fails
        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        // if someone frees up some crucible disks, then insertion should work
        set_crucible_dataset_size_used(
            datastore,
            config.sleds[0].u2s[0].crucible_dataset_id,
            external::ByteCount::from_gibibytes_u32(200).into(),
        )
        .await;

        let vmm = datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that local storage allocations do not share a U2
    #[tokio::test]
    async fn local_storage_allocation_fail_no_share_u2() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_fail_no_share_u2");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with one U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: String::from("phys0"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                        .parse()
                        .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                }],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with two local storage disks
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local1".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    },
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    },
                ],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        // make sure that insertion fails
        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that multiple local storage allocations can use multiple U2s
    #[tokio::test]
    async fn local_storage_allocation_multiple_u2() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_multiple_u2");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with two U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:201::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                ],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with two local storage disks
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local1".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    },
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    },
                ],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        // make sure that insertion succeeds
        let vmm = datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that multiple local storage allocations will not partially
    /// succeed
    #[tokio::test]
    async fn local_storage_allocation_fail_no_partial_success() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_fail_no_partial_success",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with two U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:201::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                ],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with two local storage disks
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local1".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                ],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // The zpool size is 1 TiB, and the control plane buffer is 250 GiB. If
        // we set the first U2's crucible dataset size_used of 300 GiB, then
        // we ensure one of the 512 GiB allocations won't work.

        set_crucible_dataset_size_used(
            datastore,
            config.sleds[0].u2s[0].crucible_dataset_id,
            external::ByteCount::from_gibibytes_u32(300).into(),
        )
        .await;

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        // make sure that insertion fails
        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        // Assert no partial allocations occurred
        {
            let (.., authz_instance) = LookupPath::new(&opctx, datastore)
                .instance_id(instance.id.into_untyped_uuid())
                .lookup_for(authz::Action::Modify)
                .await
                .expect("instance must exist");

            let disks = datastore
                .instance_list_disks(
                    &opctx,
                    &authz_instance,
                    &PaginatedBy::Name(DataPageParams {
                        marker: None,
                        direction: dropshot::PaginationOrder::Ascending,
                        limit: std::num::NonZeroU32::new(
                            MAX_DISKS_PER_INSTANCE,
                        )
                        .unwrap(),
                    }),
                )
                .await
                .unwrap();

            for disk in disks {
                let db::datastore::Disk::LocalStorage(disk) = disk else {
                    panic!("wrong disk type");
                };

                assert!(disk.local_storage_dataset_allocation.is_none());
            }
        }

        // if someone frees up some crucible disks, then insertion should work
        set_crucible_dataset_size_used(
            datastore,
            config.sleds[0].u2s[0].crucible_dataset_id,
            external::ByteCount::from_gibibytes_u32(200).into(),
        )
        .await;

        let vmm = datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that multiple local storage allocations work with one of them
    /// existing already
    #[tokio::test]
    async fn local_storage_allocation_multiple_with_one_already() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_multiple_with_one_already",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with two U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:201::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                ],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with two local storage disks
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local1".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                ],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // One of the local storage have been allocated already.

        set_local_storage_unencrypted_allocation(
            datastore,
            config.instances[0].disks[0].id,
            config.sleds[0].u2s[0].local_storage_unencrypted_dataset_id,
            ExternalZpoolUuid::from_untyped_uuid(
                config.sleds[0].u2s[0].zpool_id.into_untyped_uuid(),
            ),
            config.sleds[0].sled_id,
            external::ByteCount::from_gibibytes_u32(512 + 10).into(),
        )
        .await;

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        let vmm = datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that multiple instances will share slices of a single U2 for
    /// local storage allocations
    #[tokio::test]
    async fn local_storage_allocation_multiple_instances_share_u2() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_multiple_instances_share_u2",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with two U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:201::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                ],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure two instances, each with two local storage disks
            instances: vec![
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local".to_string(),
                    ncpus: 32,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    affinity: None,
                    disks: vec![
                        LocalStorageTestInstanceDisk {
                            id: Uuid::new_v4(),
                            name: external::Name::try_from(
                                "local1".to_string(),
                            )
                            .unwrap(),
                            size: external::ByteCount::from_gibibytes_u32(128),
                        },
                        LocalStorageTestInstanceDisk {
                            id: Uuid::new_v4(),
                            name: external::Name::try_from(
                                "local2".to_string(),
                            )
                            .unwrap(),
                            size: external::ByteCount::from_gibibytes_u32(128),
                        },
                    ],
                },
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local2".to_string(),
                    ncpus: 32,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    affinity: None,
                    disks: vec![
                        LocalStorageTestInstanceDisk {
                            id: Uuid::new_v4(),
                            name: external::Name::try_from(
                                "local21".to_string(),
                            )
                            .unwrap(),
                            size: external::ByteCount::from_gibibytes_u32(128),
                        },
                        LocalStorageTestInstanceDisk {
                            id: Uuid::new_v4(),
                            name: external::Name::try_from(
                                "local22".to_string(),
                            )
                            .unwrap(),
                            size: external::ByteCount::from_gibibytes_u32(128),
                        },
                    ],
                },
            ],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        for instance in &config.instances {
            let instance =
                Instance::from_local_storage_test_instance(&instance);

            // the output of the find targets query does not currently take
            // required local storage allocations into account
            assert_eq!(instance.find_targets(datastore).await.len(), 1);

            let vmm = datastore
                .sled_reservation_create(
                    opctx,
                    instance.id,
                    PropolisUuid::new_v4(),
                    instance.resources(),
                    db::model::SledReservationConstraints::none(),
                    SledReservationReason::Start,
                )
                .await
                .unwrap();

            assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());
        }

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that multiple local storage allocations won't work if one of them
    /// exists already but the second would result in the zpool running out of
    /// space
    #[tokio::test]
    async fn local_storage_allocation_fail_multiple_with_existing_no_space() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_fail_multiple_with_existing_no_space",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with two U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:201::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                ],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure an instance with two local storage disks
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local1".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                ],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;
        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // One of the local storage have been allocated already to the first U2

        set_local_storage_unencrypted_allocation(
            datastore,
            config.instances[0].disks[0].id,
            config.sleds[0].u2s[0].local_storage_unencrypted_dataset_id,
            ExternalZpoolUuid::from_untyped_uuid(
                config.sleds[0].u2s[0].zpool_id.into_untyped_uuid(),
            ),
            config.sleds[0].sled_id,
            external::ByteCount::from_gibibytes_u32(512 + 10).into(),
        )
        .await;

        // The zpool size is 1 TiB, and the control plane buffer is 250 GiB. If
        // we set the second U2's crucible dataset size_used of 300 GiB, then
        // we ensure the second of the 512 GiB allocations won't work.

        set_crucible_dataset_size_used(
            datastore,
            config.sleds[0].u2s[1].crucible_dataset_id,
            external::ByteCount::from_gibibytes_u32(300).into(),
        )
        .await;

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that a full rack can have one VMM take all the U.2s on each sled
    #[tokio::test]
    async fn local_storage_allocation_full_rack() {
        let logctx = dev::test_setup_log("local_storage_allocation_full_rack");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut config = LocalStorageTest {
            sleds: vec![],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![],
        };

        const MAX_U2_PER_INSTANCE: usize = 10;

        for i in 0..32 {
            let mut u2s = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                u2s.push(LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: format!("phys_{i}_{n}"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: format!(
                        "[fd00:1122:3344:{i}{n:02x}::1]:12345"
                    )
                    .parse()
                    .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                });
            }

            config.sleds.push(LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: format!("sled_{i}"),
                u2s,
            });

            let mut disks = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                disks.push(LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from(format!("local-{i}-{n}"))
                        .unwrap(),
                    size: external::ByteCount::from_gibibytes_u32(512),
                });
            }

            config.instances.push(LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: format!("inst{i}"),
                // consume all the available threads
                ncpus: 128,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks,
            });
        }

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let mut vmms = vec![];

        for (i, config_instance) in config.instances.iter().enumerate() {
            let instance =
                Instance::from_local_storage_test_instance(&config_instance);

            // the output of the find targets query does not currently take
            // required local storage allocations into account, but each VMM
            // will occupy all the available threads on a sled.
            assert_eq!(instance.find_targets(datastore).await.len(), 32 - i);

            let vmm = datastore
                .sled_reservation_create(
                    opctx,
                    instance.id,
                    PropolisUuid::new_v4(),
                    instance.resources(),
                    db::model::SledReservationConstraints::none(),
                    SledReservationReason::Start,
                )
                .await
                .unwrap();

            vmms.push(vmm);
        }

        let sleds: HashSet<_> =
            vmms.into_iter().map(|vmm| vmm.sled_id).collect();

        assert_eq!(sleds.len(), 32);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that a full rack can have one VMM take all the U.2s on each sled,
    /// where the sled reservations happen concurrently in chunks
    #[tokio::test]
    async fn local_storage_allocation_full_rack_concurrent() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_full_rack_concurrent",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut config = LocalStorageTest {
            sleds: vec![],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![],
        };

        const MAX_U2_PER_INSTANCE: usize = 10;

        for i in 0..32 {
            let mut u2s = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                u2s.push(LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: format!("phys_{i}_{n}"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: format!(
                        "[fd00:1122:3344:{i}{n:02x}::1]:12345"
                    )
                    .parse()
                    .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                });
            }

            config.sleds.push(LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: format!("sled_{i}"),
                u2s,
            });

            let mut disks = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                disks.push(LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from(format!("local-{i}-{n}"))
                        .unwrap(),
                    size: external::ByteCount::from_gibibytes_u32(512),
                });
            }

            config.instances.push(LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: format!("inst{i}"),
                // consume all the available threads
                ncpus: 128,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks,
            });
        }

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let mut vmms = vec![];

        // Reserve the instances concurrently in chunks - 8 at a time, because
        // that's the maximum concurrent claims that qorb currently supports.
        for chunk in config.instances.chunks(8) {
            let mut jhs = vec![];

            for (i, config_instance) in chunk.iter().enumerate() {
                let instance = Instance::from_local_storage_test_instance(
                    &config_instance,
                );

                let datastore = datastore.clone();

                let opctx = opctx.child(BTreeMap::from([(
                    String::from("task"),
                    format!("{i}"),
                )]));

                let jh = tokio::spawn(async move {
                    datastore
                        .sled_reservation_create_inner(
                            &opctx,
                            instance.id,
                            PropolisUuid::new_v4(),
                            instance.resources(),
                            db::model::SledReservationConstraints::none(),
                            SledReservationReason::Start,
                            &mut StdRng::from_os_rng(),
                        )
                        .await
                        .unwrap()
                });

                jhs.push(jh);
            }

            for jh in jhs {
                let vmm = jh.await.unwrap();
                vmms.push(vmm);
            }
        }

        let sleds: HashSet<_> =
            vmms.into_iter().map(|vmm| vmm.sled_id).collect();

        assert_eq!(sleds.len(), 32);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that a full rack can have one VMM take all the U.2s on each sled,
    /// where the sled reservations happen concurrently in chunks, and multiple
    /// requests for the same instance occur.
    #[tokio::test]
    async fn local_storage_allocation_full_rack_concurrent_multi() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_full_rack_concurrent_multi",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut config = LocalStorageTest {
            sleds: vec![],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![],
        };

        const MAX_U2_PER_INSTANCE: usize = 10;

        for i in 0..32 {
            let mut u2s = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                u2s.push(LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: format!("phys_{i}_{n}"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: format!(
                        "[fd00:1122:3344:{i}{n:02x}::1]:12345"
                    )
                    .parse()
                    .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                });
            }

            config.sleds.push(LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: format!("sled_{i}"),
                u2s,
            });

            let mut disks = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                disks.push(LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from(format!("local-{i}-{n}"))
                        .unwrap(),
                    size: external::ByteCount::from_gibibytes_u32(512),
                });
            }

            config.instances.push(LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: format!("inst{i}"),
                // consume all the available threads
                ncpus: 128,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks,
            });
        }

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let mut vmms = vec![];

        let mut success = 0;

        // Reserve the instances concurrently in chunks - 4 at a time, because
        // qorb currently supports a max of 8, and we're issuing the same
        // request twice.
        for chunk in config.instances.chunks(4) {
            let mut jhs = vec![];

            for (i, config_instance) in chunk.iter().enumerate() {
                let instance = Instance::from_local_storage_test_instance(
                    &config_instance,
                );

                // Issue the same request twice: one should succeed, and the
                // other should be blocked from succeeding due to the UNIQUE
                // constraint.

                for _ in 0..2 {
                    let datastore = datastore.clone();

                    let opctx = opctx.child(BTreeMap::from([(
                        String::from("task"),
                        format!("{i}"),
                    )]));

                    let jh = tokio::spawn({
                        let resources = instance.resources();

                        async move {
                            datastore
                                .sled_reservation_create_inner(
                                    &opctx,
                                    instance.id,
                                    PropolisUuid::new_v4(),
                                    resources,
                                    db::model::SledReservationConstraints::none(
                                    ),
                                    SledReservationReason::Start,
                                    &mut StdRng::from_os_rng(),
                                )
                                .await
                        }
                    });

                    jhs.push(jh);
                }
            }

            for jh in jhs {
                let vmm = match jh.await.unwrap() {
                    Ok(vmm) => {
                        success += 1;
                        vmm
                    }

                    Err(SledReservationTransactionError::Reservation(
                        SledReservationError::NotFound,
                    )) => {
                        // If the two sled reservation requests for the same
                        // instance execute concurrently, and one creates a sled
                        // reservation (plus local storage allocations), the
                        // second one may bail out because the iterator that
                        // returns local storage allocations to try _may_ detect
                        // that there is no more space available and bail out of
                        // the search with a NotFound. If this is going to
                        // happen it's likely it will happen for the last
                        // instance's second request, as there really won't be
                        // any space left to try.
                        //
                        // Eat this error and double check number of VMMs later.
                        continue;
                    }

                    Err(SledReservationTransactionError::Reservation(
                        SledReservationError::ReservationExists {
                            reservation_reason: SledReservationReason::Start,
                        },
                    )) => {
                        // Eat this, it's expected: it'll be returned when one
                        // of the two concurrent requests are blocked from
                        // succeeding.
                        continue;
                    }

                    Err(e) => panic!("{e:?}"),
                };

                vmms.push(vmm);
            }
        }

        assert_eq!(success, 32);

        let sleds: HashSet<_> =
            vmms.into_iter().map(|vmm| vmm.sled_id).collect();

        assert_eq!(sleds.len(), 32);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that four sleds can have _many_ VMMs (enough to fully use all
    /// cpus) allocate local storage, where the sled reservations happen
    /// concurrently in chunks.
    #[tokio::test]
    async fn local_storage_allocation_four_sleds_concurrent_small() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_four_sleds_concurrent_small",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut config = LocalStorageTest {
            sleds: vec![],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![],
        };

        const MAX_U2_PER_INSTANCE: usize = 10;

        // Only define a few sleds, otherwise this test takes a considerable
        // amount of time adding records to cockroach.

        const NUM_SLEDS: usize = 4;

        for i in 0..NUM_SLEDS {
            let mut u2s = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                u2s.push(LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: format!("phys_{i}_{n}"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: format!(
                        "[fd00:1122:3344:{i}{n:02x}::1]:12345"
                    )
                    .parse()
                    .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                });
            }

            config.sleds.push(LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: format!("sled_{i}"),
                u2s,
            });
        }

        // Each instance requires 2 cpus. At 128 hardware threads per sled we
        // need 64 instances to fully consume all available hardware threads.

        for i in 0..(64 * NUM_SLEDS) {
            let mut disks = vec![];

            for n in 0..MAX_U2_PER_INSTANCE {
                disks.push(LocalStorageTestInstanceDisk {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from(format!("local-{i}-{n}"))
                        .unwrap(),

                    // 64 instances per sled, each with a disk on every U.2. The
                    // provisionable size of each U.2 is (1024 - 250) G = 774 G,
                    // less overhead (4 MiB per GiB) = ~771.0 G, so ~12.05 G per
                    // disk: use 12 G.
                    size: external::ByteCount::from_gibibytes_u32(12),
                });
            }

            config.instances.push(LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: format!("inst{i}"),
                ncpus: 2,
                // 64 instances per sled, where each sled has 56 GB of reservoir
                // RAM = 875 MB per instance
                memory: external::ByteCount::from_mebibytes_u32(512),
                affinity: None,
                disks,
            });
        }

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let mut vmms = vec![];

        // Reserve the instances concurrently in chunks - 8 at a time, because
        // that's the maximum concurrent claims that qorb currently supports.
        for chunk in config.instances.chunks(8) {
            let mut jhs = vec![];

            for (i, config_instance) in chunk.iter().enumerate() {
                let instance = Instance::from_local_storage_test_instance(
                    &config_instance,
                );

                let datastore = datastore.clone();

                let opctx = opctx.child(BTreeMap::from([(
                    String::from("task"),
                    format!("{i}"),
                )]));

                let jh = tokio::spawn(async move {
                    datastore
                        .sled_reservation_create_inner(
                            &opctx,
                            instance.id,
                            PropolisUuid::new_v4(),
                            instance.resources(),
                            db::model::SledReservationConstraints::none(),
                            SledReservationReason::Start,
                            &mut StdRng::from_os_rng(),
                        )
                        .await
                        .unwrap()
                });

                jhs.push(jh);
            }

            for jh in jhs {
                let vmm = jh.await.unwrap();
                vmms.push(vmm);
            }
        }

        assert_eq!(vmms.len(), (64 * NUM_SLEDS));

        let sleds: HashSet<_> =
            vmms.into_iter().map(|vmm| vmm.sled_id).collect();

        assert_eq!(sleds.len(), NUM_SLEDS);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that an affinity grouping will cause instances with local storage
    /// to fail allocation even if there's space left.
    #[tokio::test]
    async fn local_storage_allocation_blocked_by_affinity() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_blocked_by_affinity");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // Two sleds, with one U2 each
            sleds: vec![
                LocalStorageTestSled {
                    sled_id: SledUuid::new_v4(),
                    sled_serial: String::from("sled_0"),
                    u2s: vec![LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    }],
                },
                LocalStorageTestSled {
                    sled_id: SledUuid::new_v4(),
                    sled_serial: String::from("sled_1"),
                    u2s: vec![LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:201::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    }],
                },
            ],
            affinity_groups: vec![LocalStorageAffinityGroup {
                id: AffinityGroupUuid::new_v4(),
                name: String::from("group-0"),
                policy: affinity::AffinityPolicy::Fail,
                failure_domain: affinity::FailureDomain::Sled,
            }],
            anti_affinity_groups: vec![],
            // Configure two instances with one local storage disk each, both in
            // the same affinity group
            instances: vec![
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local".to_string(),
                    ncpus: 2,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    affinity: Some((Affinity::Positive, 0)),
                    disks: vec![LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(600),
                    }],
                },
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local2".to_string(),
                    ncpus: 2,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    affinity: Some((Affinity::Positive, 0)),
                    disks: vec![LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(600),
                    }],
                },
            ],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // The first instance's sled reservation should succeed, there's enough
        // space for the disk

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 2);

        // make sure that insertion works
        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        // The second instance's sled reservation should not succeed, because
        // the affinity group's policy is set to Fail, and there isn't enough
        // space for the second instance's disk on the one sled.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[1]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 2);

        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that an anti-affinity grouping will be honoured for instances
    /// with local storage.
    #[tokio::test]
    async fn local_storage_allocation_blocked_by_anti_affinity() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_blocked_by_anti_affinity",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with one U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: String::from("phys0"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                        .parse()
                        .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                }],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![LocalStorageAntiAffinityGroup {
                id: AntiAffinityGroupUuid::new_v4(),
                name: String::from("anti-group-0"),
                policy: affinity::AffinityPolicy::Fail,
                failure_domain: affinity::FailureDomain::Sled,
            }],
            // Configure two instances with one local storage disk each, both in
            // the same anti-affinity group
            instances: vec![
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local".to_string(),
                    ncpus: 2,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    affinity: Some((Affinity::Negative, 0)),
                    disks: vec![LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    }],
                },
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local2".to_string(),
                    ncpus: 2,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    affinity: Some((Affinity::Negative, 0)),
                    disks: vec![LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    }],
                },
            ],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // The first instance's sled reservation should succeed

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        // make sure that insertion works
        let vmm = datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        assert_eq!(vmm.sled_id, config.sleds[0].sled_id.into());

        // The second instance's sled reservation should not succeed, because
        // the anti-affinity group's policy is set to Fail.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[1]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that instances with local storage honour the reservation
    /// constraints.
    #[tokio::test]
    async fn local_storage_allocation_blocked_by_constraint() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_blocked_by_constraint",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with one U2, and another with two U2s
            sleds: vec![
                LocalStorageTestSled {
                    sled_id: SledUuid::new_v4(),
                    sled_serial: String::from("sled_0"),
                    u2s: vec![LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    }],
                },
                LocalStorageTestSled {
                    sled_id: SledUuid::new_v4(),
                    sled_serial: String::from("sled_1"),
                    u2s: vec![
                        LocalStorageTestSledU2 {
                            physical_disk_id: PhysicalDiskUuid::new_v4(),
                            physical_disk_serial: String::from("phys1"),

                            zpool_id: ZpoolUuid::new_v4(),
                            control_plane_storage_buffer:
                                external::ByteCount::from_gibibytes_u32(250),

                            inventory_total_size:
                                external::ByteCount::from_gibibytes_u32(1024),

                            crucible_dataset_id: DatasetUuid::new_v4(),
                            crucible_dataset_addr:
                                "[fd00:1122:3344:201::1]:12345".parse().unwrap(),

                            local_storage_unencrypted_dataset_id:
                                DatasetUuid::new_v4(),
                        },
                        LocalStorageTestSledU2 {
                            physical_disk_id: PhysicalDiskUuid::new_v4(),
                            physical_disk_serial: String::from("phys2"),

                            zpool_id: ZpoolUuid::new_v4(),
                            control_plane_storage_buffer:
                                external::ByteCount::from_gibibytes_u32(250),

                            inventory_total_size:
                                external::ByteCount::from_gibibytes_u32(1024),

                            crucible_dataset_id: DatasetUuid::new_v4(),
                            crucible_dataset_addr:
                                "[fd00:1122:3344:202::1]:12345".parse().unwrap(),

                            local_storage_unencrypted_dataset_id:
                                DatasetUuid::new_v4(),
                        },
                    ],
                },
            ],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure one instance with two local storage disks
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local1".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    },
                ],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // If there's a constraint that this instance must use sled_0, it cannot
        // succeed, as it needs two local storage allocations (which it could
        // get if it was allowed to use sled_1).

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 2);

        // make sure that insertion fails if we are restricted to sled_0
        let constraints = db::model::SledReservationConstraintBuilder::new()
            .must_select_from(&[config.sleds[0].sled_id])
            .build();

        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                constraints,
                SledReservationReason::Start,
            )
            .await
            .unwrap_err();

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Ensure that after sled reservation, local storage disks cannot be
    /// attached to instances, even if they don't yet have a VMM.
    #[tokio::test]
    async fn local_storage_disk_no_attach_after_reservation() {
        let logctx = dev::test_setup_log(
            "local_storage_disk_no_attach_after_reservation",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled with two U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys0"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                    LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: String::from("phys1"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: "[fd00:1122:3344:102::1]:12345"
                            .parse()
                            .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    },
                ],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure one instance with two local storage disks. One will be
            // detached before sled reservation.
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                affinity: None,
                disks: vec![
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local1".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    },
                    LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(64),
                    },
                ],
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        // Detach the second disk from the instance
        let (.., authz_instance) = LookupPath::new(&opctx, datastore)
            .instance_id(instance.id.into_untyped_uuid())
            .lookup_for(authz::Action::Modify)
            .await
            .expect("instance must exist");

        let (.., authz_disk) = LookupPath::new(&opctx, datastore)
            .disk_id(config.instances[0].disks[1].id)
            .lookup_for(authz::Action::Read)
            .await
            .expect("disk must exist");

        datastore
            .instance_detach_disk(&opctx, &authz_instance, &authz_disk)
            .await
            .unwrap();

        // the output of the find targets query does not currently take required
        // local storage allocations into account
        assert_eq!(instance.find_targets(datastore).await.len(), 1);

        datastore
            .sled_reservation_create(
                opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        // Try to attach the second disk to the instance - it should fail.

        let e = datastore
            .instance_attach_disk(
                &opctx,
                &authz_instance,
                &authz_disk,
                MAX_DISKS_PER_INSTANCE,
            )
            .await
            .expect_err("instance_attach_disk succeeded");

        let expected_message =
            "cannot attach local storage disk: instance is starting";

        match e {
            Error::Conflict { message } => {
                assert!(message.external_message().contains(&expected_message));
            }

            _ => {
                assert!(false);
            }
        }

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure that if a sled reservation requesting local storage fails due to
    // not having enough VMM resources, no local storage allocation records are
    // created.
    #[tokio::test]
    async fn local_storage_allocation_fail_due_to_vmm_resources() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_fail_due_to_vmm_resources",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with one U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: vec![LocalStorageTestSledU2 {
                    physical_disk_id: PhysicalDiskUuid::new_v4(),
                    physical_disk_serial: String::from("phys0"),

                    zpool_id: ZpoolUuid::new_v4(),
                    control_plane_storage_buffer:
                        external::ByteCount::from_gibibytes_u32(250),

                    inventory_total_size:
                        external::ByteCount::from_gibibytes_u32(1024),

                    crucible_dataset_id: DatasetUuid::new_v4(),
                    crucible_dataset_addr: "[fd00:1122:3344:101::1]:12345"
                        .parse()
                        .unwrap(),

                    local_storage_unencrypted_dataset_id: DatasetUuid::new_v4(),
                }],
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Configure two instances with one local storage disk each
            instances: vec![
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local".to_string(),
                    affinity: None,
                    // consume _almost_ all available threads
                    ncpus: 96,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    disks: vec![LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    }],
                },
                LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: "local2".to_string(),
                    // consume _almost_ all available threads
                    ncpus: 96,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    affinity: None,
                    disks: vec![LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from("local2".to_string())
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    }],
                },
            ],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Insertion shouldn't work twice due to the CPU required for this VMM.
        // Run these in tokio tasks to issue the requests in parallel.

        let jh1 = tokio::spawn({
            let datastore = db.datastore().clone();
            let opctx =
                OpContext::for_tests(logctx.log.clone(), datastore.clone());

            let instance = Instance::from_local_storage_test_instance(
                &config.instances[0],
            );
            let instance_id = instance.id;
            let resources = instance.resources();

            async move {
                datastore
                    .sled_reservation_create(
                        &opctx,
                        instance_id,
                        PropolisUuid::new_v4(),
                        resources,
                        db::model::SledReservationConstraints::none(),
                        SledReservationReason::Start,
                    )
                    .await
            }
        });

        let jh2 = tokio::spawn({
            let datastore = db.datastore().clone();
            let opctx =
                OpContext::for_tests(logctx.log.clone(), datastore.clone());

            let instance = Instance::from_local_storage_test_instance(
                &config.instances[1],
            );
            let instance_id = instance.id;
            let resources = instance.resources();

            async move {
                datastore
                    .sled_reservation_create(
                        &opctx,
                        instance_id,
                        PropolisUuid::new_v4(),
                        resources,
                        db::model::SledReservationConstraints::none(),
                        SledReservationReason::Start,
                    )
                    .await
            }
        });

        let result1 = jh1.await.unwrap();
        let result2 = jh2.await.unwrap();

        {
            // Assert one VMM was allocated
            match (result1, result2) {
                (Ok(_), Err(_)) | (Err(_), Ok(_)) => {
                    // Only one was allocated
                }

                (Err(_), Err(_)) => {
                    panic!("expected one allocation to succeed");
                }

                (Ok(_), Ok(_)) => {
                    panic!("only one allocation should have succeeded");
                }
            }
        }

        // Assert only one allocation record was created, as only one VMM was
        // allocated

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert_eq!(allocation_records.len(), 1);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_sled_reservation_update_for_migrate_success() {
        let logctx = dev::test_setup_log(
            "test_sled_reservation_update_for_migrate_success",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Insert one active, one target record

        use nexus_db_schema::schema::sled_resource_vmm::dsl;

        let active_vmm_id = PropolisUuid::new_v4();
        let target_vmm_id = PropolisUuid::new_v4();
        let instance_id = InstanceUuid::new_v4();

        diesel::insert_into(dsl::sled_resource_vmm)
            .values(SledResourceVmm::new(
                active_vmm_id,
                instance_id,
                SledUuid::new_v4(),
                db::model::Resources::new(
                    32,
                    ByteCount::try_from(1024).unwrap(),
                    ByteCount::try_from(1024).unwrap(),
                ),
                SledResourceVmmState::Active,
            ))
            .execute_async(&*conn)
            .await
            .unwrap();

        diesel::insert_into(dsl::sled_resource_vmm)
            .values(SledResourceVmm::new(
                target_vmm_id,
                instance_id,
                SledUuid::new_v4(),
                db::model::Resources::new(
                    32,
                    ByteCount::try_from(1024).unwrap(),
                    ByteCount::try_from(1024).unwrap(),
                ),
                SledResourceVmmState::Target,
            ))
            .execute_async(&*conn)
            .await
            .unwrap();

        datastore
            .sled_reservation_update_for_migrate_success(
                &opctx,
                db::datastore::sled::MigrateSuccessUpdate {
                    active_vmm_id: *active_vmm_id.as_untyped_uuid(),
                    target_vmm_id: *target_vmm_id.as_untyped_uuid(),
                    instance_id: *instance_id.as_untyped_uuid(),
                },
            )
            .await
            .unwrap();

        // Assert the state changes

        let previously_active_vmm = dsl::sled_resource_vmm
            .filter(dsl::id.eq(to_db_typed_uuid(active_vmm_id)))
            .select(SledResourceVmm::as_select())
            .get_result_async(&*conn)
            .await
            .unwrap();

        assert_eq!(
            previously_active_vmm.state,
            SledResourceVmmState::Tombstoned,
        );

        let previously_target_vmm = dsl::sled_resource_vmm
            .filter(dsl::id.eq(to_db_typed_uuid(target_vmm_id)))
            .select(SledResourceVmm::as_select())
            .get_result_async(&*conn)
            .await
            .unwrap();

        assert_eq!(previously_target_vmm.state, SledResourceVmmState::Active);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_sled_reservation_update_for_migrate_success_deleted() {
        let logctx = dev::test_setup_log(
            "test_sled_reservation_update_for_migrate_success_deleted",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Insert only the target record, imagining the active one has already
        // been deleted

        use nexus_db_schema::schema::sled_resource_vmm::dsl;

        let target_vmm_id = PropolisUuid::new_v4();
        let instance_id = InstanceUuid::new_v4();

        diesel::insert_into(dsl::sled_resource_vmm)
            .values(SledResourceVmm::new(
                target_vmm_id,
                instance_id,
                SledUuid::new_v4(),
                db::model::Resources::new(
                    32,
                    ByteCount::try_from(1024).unwrap(),
                    ByteCount::try_from(1024).unwrap(),
                ),
                SledResourceVmmState::Target,
            ))
            .execute_async(&*conn)
            .await
            .unwrap();

        datastore
            .sled_reservation_update_for_migrate_success(
                &opctx,
                db::datastore::sled::MigrateSuccessUpdate {
                    // imagining the active one is already deleted, make this a
                    // random UUID to test that the function doesn't fail if the
                    // record isn't there.
                    active_vmm_id: Uuid::new_v4(),
                    target_vmm_id: *target_vmm_id.as_untyped_uuid(),
                    instance_id: *instance_id.as_untyped_uuid(),
                },
            )
            .await
            .unwrap();

        // Assert the state change

        let previously_target_vmm = dsl::sled_resource_vmm
            .filter(dsl::id.eq(to_db_typed_uuid(target_vmm_id)))
            .select(SledResourceVmm::as_select())
            .get_result_async(&*conn)
            .await
            .unwrap();

        assert_eq!(previously_target_vmm.state, SledResourceVmmState::Active);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure that Nexus does not perform an instance reservation with local
    // storage if a rendezvous dataset is marked no_provision = true.
    #[tokio::test]
    async fn local_storage_allocation_no_reserve_no_provision() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_no_reserve_no_provision",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("sled-phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:101::{i}]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: String::from("local"),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(32),
                disks: (0..10)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Before attempting sled reservation, mark the rendezvous dataset
        // no_provision.

        set_local_storage_unencrypted_dataset_no_provision(
            datastore,
            config.sleds[0].u2s[0].local_storage_unencrypted_dataset_id,
        )
        .await;

        // Now attempt the reservation.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        let result = datastore
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
                &mut StdRng::from_os_rng(),
            )
            .await;

        assert!(matches!(
            result,
            Err(SledReservationTransactionError::Reservation(
                SledReservationError::NotFound
            )),
        ));

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert!(allocation_records.is_empty());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure that Nexus does not perform an instance reservation with local
    // storage if a rendezvous dataset is tombstoned.
    #[tokio::test]
    async fn local_storage_allocation_no_reserve_tombstoned() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_no_reserve_tombstoned",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("sled-phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:101::{i}]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: String::from("local"),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(32),
                disks: (0..10)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Before attempting sled reservation, tombstone the rendezvous dataset

        set_local_storage_unencrypted_dataset_tombstoned(
            datastore,
            config.sleds[0].u2s[0].local_storage_unencrypted_dataset_id,
        )
        .await;

        // Now attempt the reservation.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        let result = datastore
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
                &mut StdRng::from_os_rng(),
            )
            .await;

        assert!(matches!(
            result,
            Err(SledReservationTransactionError::Reservation(
                SledReservationError::NotFound
            )),
        ));

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert!(allocation_records.is_empty());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure that Nexus does not perform an instance reservation with local
    // storage if a sled is expunged.
    #[tokio::test]
    async fn local_storage_allocation_no_reserve_sled_expunge() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_no_reserve_sled_expunge",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("sled-phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:101::{i}]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: String::from("local"),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(32),
                disks: (0..10)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Before attempting sled reservation, expunge the sled

        set_sled_expunged(datastore, &opctx, config.sleds[0].sled_id).await;

        // Now attempt the reservation.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        let result = datastore
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
                &mut StdRng::from_os_rng(),
            )
            .await;

        assert!(matches!(
            result,
            Err(SledReservationTransactionError::Reservation(
                SledReservationError::NotFound
            )),
        ));

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert!(allocation_records.is_empty());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure that Nexus does not perform an instance reservation with local
    // storage if a physical disk is expunged.
    #[tokio::test]
    async fn local_storage_allocation_no_reserve_disk_expunge() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_no_reserve_disk_expunge",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("sled-phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:101::{i}]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: String::from("local"),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(32),
                disks: (0..10)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Before attempting sled reservation, expunge a disk

        set_disk_expunged(
            datastore,
            &opctx,
            config.sleds[0].u2s[0].physical_disk_id,
        )
        .await;

        // Now attempt the reservation.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        let result = datastore
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
                &mut StdRng::from_os_rng(),
            )
            .await;

        assert!(matches!(
            result,
            Err(SledReservationTransactionError::Reservation(
                SledReservationError::NotFound
            )),
        ));

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert!(allocation_records.is_empty());

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure Nexus successfully performs an instance reservation even if some
    // datasets are marked no_provision.
    #[tokio::test]
    async fn local_storage_allocation_partial_no_provision() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_partial_no_provision",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("sled-phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:101::{i}]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: String::from("local"),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(32),
                // Note here that only 5 local storage disks are requested.
                disks: (0..5)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Before attempting sled reservation, mark every other disk as
        // no_provision

        for i in 0..5 {
            set_local_storage_unencrypted_dataset_no_provision(
                datastore,
                config.sleds[0].u2s[i * 2].local_storage_unencrypted_dataset_id,
            )
            .await;
        }

        // Now attempt the reservation.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        datastore
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
                &mut StdRng::from_os_rng(),
            )
            .await
            .unwrap();

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert_eq!(allocation_records.len(), 5);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure Nexus successfully performs an instance reservation even if some
    // datasets are tombstoned.
    #[tokio::test]
    async fn local_storage_allocation_partial_tombstone() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_partial_tombstone");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("sled-phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:101::{i}]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: String::from("local"),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(32),
                // Note here that only 5 local storage disks are requested.
                disks: (0..5)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Before attempting sled reservation, tombstone every other disk

        for i in 0..5 {
            set_local_storage_unencrypted_dataset_tombstoned(
                datastore,
                config.sleds[0].u2s[i * 2].local_storage_unencrypted_dataset_id,
            )
            .await;
        }

        // Now attempt the reservation.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        datastore
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
                &mut StdRng::from_os_rng(),
            )
            .await
            .unwrap();

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert_eq!(allocation_records.len(), 5);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure Nexus successfully performs an instance reservation even if some
    // physical disks are expunged.
    #[tokio::test]
    async fn local_storage_allocation_partial_expunge() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_partial_expunge");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("sled-phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:101::{i}]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: String::from("local"),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(32),
                // Note here that only 5 local storage disks are requested.
                disks: (0..5)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Before attempting sled reservation, expunge every other disk

        for i in 0..5 {
            set_disk_expunged(
                datastore,
                &opctx,
                config.sleds[0].u2s[i * 2].physical_disk_id,
            )
            .await;
        }

        // Now attempt the reservation.

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        datastore
            .sled_reservation_create_inner(
                &opctx,
                instance.id,
                PropolisUuid::new_v4(),
                instance.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
                &mut StdRng::from_os_rng(),
            )
            .await
            .unwrap();

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert_eq!(allocation_records.len(), 5);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure that if a disk is deleted, no local storage allocation records are
    // created for that disk.
    #[tokio::test]
    async fn local_storage_allocation_no_zombies() {
        let logctx = dev::test_setup_log("local_storage_allocation_no_zombies");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with ten U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("phys-{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:10{i}::1]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(16),
                disks: (0..10)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Before "deleting" a disk, query for all local storage attached to an
        // instance

        let local_storage_disks: Vec<LocalStorageDisk> = datastore
            .instance_list_disks_on_conn(
                &conn,
                instance.id.into_untyped_uuid(),
                &PaginatedBy::Name(DataPageParams {
                    marker: None,
                    direction: dropshot::PaginationOrder::Ascending,
                    limit: std::num::NonZeroU32::new(MAX_DISKS_PER_INSTANCE)
                        .unwrap(),
                }),
            )
            .await
            .unwrap()
            .into_iter()
            .filter_map(|disk| match disk {
                db::datastore::Disk::LocalStorage(disk) => Some(disk),
                db::datastore::Disk::Crucible(_) => None,
            })
            .collect();

        // Choose allocations based on the stale disk list, as the reservation
        // loop would have.

        let allocations = {
            let zpools_for_sled =
                DataStore::zpool_get_for_sled_reservation_on_conn(
                    &conn,
                    &opctx,
                    config.sleds[0].sled_id,
                )
                .await
                .unwrap();

            choose_local_storage_allocations(
                &zpools_for_sled,
                &local_storage_disks,
                &mut StdRng::from_os_rng(),
            )
            .unwrap()
        };

        // Set `time_deleted` on the first disk

        {
            let disk_id = config.instances[0].disks[0].id;

            use nexus_db_schema::schema::disk::dsl;

            diesel::update(dsl::disk)
                .filter(dsl::id.eq(disk_id))
                .set(dsl::time_deleted.eq(Utc::now()))
                .execute_async(&*conn)
                .await
                .unwrap();
        };

        // The insertion CTE must not create any records for allocations that
        // reference a deleted disk.

        let resource = SledResourceVmm::new(
            PropolisUuid::new_v4(),
            instance.id,
            config.sleds[0].sled_id,
            instance.resources(),
            SledReservationReason::Start.into(),
        );

        let result = sled_insert_resource_query(
            &resource,
            &LocalStorageAllocationRequired::Yes { allocations },
        )
        .execute_async(&*conn)
        .await;

        assert_eq!(result, Ok(0));

        // The reservation loop treats zero inserted rows plus a deleted disk
        // as a terminal failure; check the signal it uses.

        assert!(
            any_request_disk_deleted_or_detached(
                &conn,
                instance.id,
                &local_storage_disks,
            )
            .await
            .unwrap()
        );

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert_eq!(allocation_records.len(), 0);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // Ensure that if a disk is detached, no local storage allocation records
    // are created for that disk.
    #[tokio::test]
    async fn local_storage_allocation_detached_fail() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_detached_fail");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with ten U2s
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("phys-{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:10{i}::1]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local".to_string(),
                affinity: None,
                ncpus: 16,
                memory: external::ByteCount::from_gibibytes_u32(16),
                disks: (0..10)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(128),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let instance =
            Instance::from_local_storage_test_instance(&config.instances[0]);

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Before "deleting" a disk, query for all local storage attached to an
        // instance

        let local_storage_disks: Vec<LocalStorageDisk> = datastore
            .instance_list_disks_on_conn(
                &conn,
                instance.id.into_untyped_uuid(),
                &PaginatedBy::Name(DataPageParams {
                    marker: None,
                    direction: dropshot::PaginationOrder::Ascending,
                    limit: std::num::NonZeroU32::new(MAX_DISKS_PER_INSTANCE)
                        .unwrap(),
                }),
            )
            .await
            .unwrap()
            .into_iter()
            .filter_map(|disk| match disk {
                db::datastore::Disk::LocalStorage(disk) => Some(disk),
                db::datastore::Disk::Crucible(_) => None,
            })
            .collect();

        // Detach the disk

        {
            let (.., authz_instance) = LookupPath::new(&opctx, datastore)
                .instance_id(instance.id.into_untyped_uuid())
                .lookup_for(authz::Action::Modify)
                .await
                .expect("instance must exist");

            let (.., authz_disk) = LookupPath::new(&opctx, datastore)
                .disk_id(config.instances[0].disks[1].id)
                .lookup_for(authz::Action::Read)
                .await
                .expect("disk must exist");

            datastore
                .instance_detach_disk(&opctx, &authz_instance, &authz_disk)
                .await
                .unwrap();
        }

        // Construct a SledResourceVmm by hand for directly calling the insert
        // resource query

        let resource = SledResourceVmm::new(
            PropolisUuid::new_v4(),
            instance.id,
            config.sleds[0].sled_id,
            instance.resources(),
            SledReservationReason::Start.into(),
        );

        // Choose allocations based on the disk list captured before the
        // detach - what we're testing here is that the insertion CTE does not
        // perform a reservation if the disk is detached.

        let allocations = {
            let zpools_for_sled =
                DataStore::zpool_get_for_sled_reservation_on_conn(
                    &conn,
                    &opctx,
                    config.sleds[0].sled_id,
                )
                .await
                .unwrap();

            choose_local_storage_allocations(
                &zpools_for_sled,
                &local_storage_disks,
                &mut StdRng::from_os_rng(),
            )
            .unwrap()
        };

        let result = sled_insert_resource_query(
            &resource,
            &LocalStorageAllocationRequired::Yes { allocations },
        )
        .execute_async(&*conn)
        .await;

        // This should insert zero rows.

        assert_eq!(result, Ok(0));

        // The reservation loop treats zero inserted rows plus a detached disk
        // as a terminal failure; check the signal it uses.

        assert!(
            any_request_disk_deleted_or_detached(
                &conn,
                instance.id,
                &local_storage_disks,
            )
            .await
            .unwrap()
        );

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert_eq!(allocation_records.len(), 0);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // A local storage assignment computed from a zpool snapshot can go stale
    // if a concurrent reservation consumes the chosen pool. The insert CTE
    // must reject the stale assignment, and a reservation computed from a
    // fresh snapshot must succeed on the remaining pool.
    #[tokio::test]
    async fn local_storage_allocation_stale_snapshot_retry() {
        let logctx = dev::test_setup_log(
            "local_storage_allocation_stale_snapshot_retry",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled with two U2s, where each U2 has room for exactly one
            // 512 GiB disk: usable space is 1024 GiB - 250 GiB buffer, and
            // each disk requires 512 GiB plus overhead.
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: (0..2)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("phys-{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:10{i}::1]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // Three instances with one 512 GiB local storage disk each: only
            // two can fit on this sled.
            instances: ["one", "two", "three"]
                .iter()
                .map(|name| LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: name.to_string(),
                    affinity: None,
                    ncpus: 2,
                    memory: external::ByteCount::from_gibibytes_u32(16),
                    disks: vec![LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("disk-{name}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    }],
                })
                .collect(),
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        let conn = datastore.pool_connection_for_tests().await.unwrap();

        // Compute an assignment for the second instance's disk. The chooser
        // is deterministic for a given rng seed, and the first instance's
        // reservation below runs against an identical snapshot with the same
        // seed, so both pick the same pool.

        let instance_two =
            Instance::from_local_storage_test_instance(&config.instances[1]);

        let instance_two_disks: Vec<LocalStorageDisk> = datastore
            .instance_list_disks_on_conn(
                &conn,
                instance_two.id.into_untyped_uuid(),
                &PaginatedBy::Name(DataPageParams {
                    marker: None,
                    direction: dropshot::PaginationOrder::Ascending,
                    limit: std::num::NonZeroU32::new(MAX_DISKS_PER_INSTANCE)
                        .unwrap(),
                }),
            )
            .await
            .unwrap()
            .into_iter()
            .filter_map(|disk| match disk {
                db::datastore::Disk::LocalStorage(disk) => Some(disk),
                db::datastore::Disk::Crucible(_) => None,
            })
            .collect();

        let stale_allocations = {
            let zpools_for_sled =
                DataStore::zpool_get_for_sled_reservation_on_conn(
                    &conn,
                    &opctx,
                    config.sleds[0].sled_id,
                )
                .await
                .unwrap();

            choose_local_storage_allocations(
                &zpools_for_sled,
                &instance_two_disks,
                &mut StdRng::seed_from_u64(0),
            )
            .unwrap()
        };

        // Reserve the first instance with the same seed; this consumes the
        // pool the stale assignment chose.

        {
            let instance = Instance::from_local_storage_test_instance(
                &config.instances[0],
            );

            datastore
                .sled_reservation_create_inner(
                    &opctx,
                    instance.id,
                    PropolisUuid::new_v4(),
                    instance.resources(),
                    db::model::SledReservationConstraints::none(),
                    SledReservationReason::Start,
                    &mut StdRng::seed_from_u64(0),
                )
                .await
                .unwrap();
        }

        // The insert CTE must reject the stale assignment: its pool no
        // longer has room. This is the signal the reservation loop consumes
        // before recomputing from a fresh snapshot.

        let resource = SledResourceVmm::new(
            PropolisUuid::new_v4(),
            instance_two.id,
            config.sleds[0].sled_id,
            instance_two.resources(),
            SledReservationReason::Start.into(),
        );

        let result = sled_insert_resource_query(
            &resource,
            &LocalStorageAllocationRequired::Yes {
                allocations: stale_allocations,
            },
        )
        .execute_async(&*conn)
        .await;

        assert_eq!(result, Ok(0));

        // A full reservation for the second instance succeeds: recomputing
        // from a fresh snapshot lands on the remaining pool.

        datastore
            .sled_reservation_create(
                &opctx,
                instance_two.id,
                PropolisUuid::new_v4(),
                instance_two.resources(),
                db::model::SledReservationConstraints::none(),
                SledReservationReason::Start,
            )
            .await
            .unwrap();

        // Both pools are now full, so a third reservation fails cleanly.

        {
            let instance = Instance::from_local_storage_test_instance(
                &config.instances[2],
            );

            datastore
                .sled_reservation_create(
                    &opctx,
                    instance.id,
                    PropolisUuid::new_v4(),
                    instance.resources(),
                    db::model::SledReservationConstraints::none(),
                    SledReservationReason::Start,
                )
                .await
                .unwrap_err();
        }

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// What happens when you ask for more disks than there are zpools?
    #[tokio::test]
    async fn local_storage_allocation_too_many() {
        let logctx = dev::test_setup_log("local_storage_allocation_too_many");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let config = LocalStorageTest {
            // One sled, with five U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: (0..5)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("phys{i}"),

                        zpool_id: ZpoolUuid::new_v4(),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:10{i}::1]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // One instance with ten local storage disks.
            instances: vec![LocalStorageTestInstance {
                id: InstanceUuid::new_v4(),
                name: "local1".to_string(),
                affinity: None,
                ncpus: 2,
                memory: external::ByteCount::from_gibibytes_u32(16),
                disks: (0..10)
                    .map(|i| LocalStorageTestInstanceDisk {
                        id: Uuid::new_v4(),
                        name: external::Name::try_from(format!("local1-{i}"))
                            .unwrap(),
                        size: external::ByteCount::from_gibibytes_u32(512),
                    })
                    .collect(),
            }],
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // Sled reservation should _not_ succeed

        {
            let instance = Instance::from_local_storage_test_instance(
                &config.instances[0],
            );
            let instance_id = instance.id;
            let resources = instance.resources();

            datastore
                .sled_reservation_create(
                    &opctx,
                    instance_id,
                    PropolisUuid::new_v4(),
                    resources,
                    db::model::SledReservationConstraints::none(),
                    SledReservationReason::Start,
                )
                .await
                .unwrap_err();
        }

        let allocation_records: Vec<_> = {
            let conn = datastore.pool_connection_for_tests().await.unwrap();

            use nexus_db_schema::schema::local_storage_unencrypted_dataset_allocation::dsl;

            dsl::local_storage_unencrypted_dataset_allocation
                .filter(dsl::time_deleted.is_null())
                .select(db::model::LocalStorageUnencryptedDatasetAllocation::as_select())
                .load_async(&*conn)
                .await
                .unwrap()
        };

        assert_eq!(allocation_records.len(), 0);

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Reserve seven instances one at a time, each with seven local storage
    /// disks sized in descending halves of a pool's usable space. The disks
    /// fit in aggregate, but whether each reservation succeeds depends on the
    /// placement choices made for the reservations before it: a pool must
    /// survive with room for the largest disk.
    ///
    /// A placement rule that always picks the roomiest fitting pool levels
    /// every pool down together and fails this workload at the seventh
    /// instance, for every rng seed. Random placement succeeds for nearly
    /// every seed; this test pins one such seed, along with fixed zpool ids
    /// so the seed selects the same pools on every run.
    #[tokio::test]
    async fn local_storage_allocation_descending_serial() {
        let logctx =
            dev::test_setup_log("local_storage_allocation_descending_serial");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let mut rng = StdRng::seed_from_u64(0);

        // Each disk is sized just over half of what remains of a pool's 774
        // GiB of usable space after the disks larger than it.
        let disk_gb: Vec<u32> = vec![388, 195, 98, 50, 26, 14, 8];

        let config = LocalStorageTest {
            // One sled, with ten U2
            sleds: vec![LocalStorageTestSled {
                sled_id: SledUuid::new_v4(),
                sled_serial: String::from("sled_0"),
                u2s: (0..10)
                    .map(|i| LocalStorageTestSledU2 {
                        physical_disk_id: PhysicalDiskUuid::new_v4(),
                        physical_disk_serial: format!("phys{i}"),

                        zpool_id: ZpoolUuid::from_untyped_uuid(
                            Uuid::from_u128(0x51ed_2001 + i),
                        ),
                        control_plane_storage_buffer:
                            external::ByteCount::from_gibibytes_u32(250),

                        inventory_total_size:
                            external::ByteCount::from_gibibytes_u32(1024),

                        crucible_dataset_id: DatasetUuid::new_v4(),
                        crucible_dataset_addr: format!(
                            "[fd00:1122:3344:10{i}::1]:12345"
                        )
                        .parse()
                        .unwrap(),

                        local_storage_unencrypted_dataset_id:
                            DatasetUuid::new_v4(),
                    })
                    .collect(),
            }],
            affinity_groups: vec![],
            anti_affinity_groups: vec![],
            // 7 instances, each with 7 disks
            instances: (0..7)
                .map(|i| LocalStorageTestInstance {
                    id: InstanceUuid::new_v4(),
                    name: format!("local{i}"),
                    affinity: None,
                    ncpus: 2,
                    memory: external::ByteCount::from_gibibytes_u32(2),
                    disks: (0..7)
                        .map(|j| LocalStorageTestInstanceDisk {
                            id: Uuid::new_v4(),
                            name: external::Name::try_from(format!(
                                "local{i}-{j}"
                            ))
                            .unwrap(),
                            size: external::ByteCount::from_gibibytes_u32(
                                disk_gb[j],
                            ),
                        })
                        .collect(),
                })
                .collect(),
        };

        setup_local_storage_allocation_test(&opctx, datastore, &config).await;

        // All reservations should succeed, issued one at a time.
        for config_instance in &config.instances {
            let instance =
                Instance::from_local_storage_test_instance(config_instance);

            datastore
                .sled_reservation_create_inner(
                    &opctx,
                    instance.id,
                    PropolisUuid::new_v4(),
                    instance.resources(),
                    db::model::SledReservationConstraints::none(),
                    SledReservationReason::Start,
                    &mut rng,
                )
                .await
                .unwrap();
        }

        validate_local_storage_allocations(&datastore).await;

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
