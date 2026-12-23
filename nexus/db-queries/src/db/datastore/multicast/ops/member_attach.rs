// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Atomic CTE for attaching instances and probes to multicast groups.
//!
//! The `valid_group` and `parent_sled` CTEs check that the group is in
//! "Creating" or "Active" and that the parent instance or probe exists. The
//! same statement retrieves the parent's `sled_id` and upserts the member.
//!
//! The upsert inserts a row in "Joining" for a new or soft-deleted member.
//! For an existing row (`time_deleted IS NULL`) with the same parent ID,
//! a different parent kind yields `AttachMemberError::ParentKindConflict`.
//! With a matching kind, a member in "Left" moves to "Joining" with the
//! current `sled_id`. A member in "Joining" or "Joined" is returned as is.
//! On success the statement returns the full member record.
//!
//! We use sentinel-based error handling (like `network_interface`): validation
//! failures trigger a CAST error with a sentinel string, which is decoded in
//! error handling to return the appropriate error type.

use std::fmt::Debug;

use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::{DateTime, Utc};
use diesel::pg::Pg;
use diesel::prelude::*;
use diesel::query_builder::*;
use diesel::result::Error as DieselError;
use diesel::sql_types::{Array, Timestamptz};
use ipnetwork::IpNetwork;
use uuid::Uuid;

use nexus_db_lookup::DbConnection;
use nexus_db_model::{
    MemberParentRef, MulticastGroupMember, MulticastGroupMemberState,
};
use omicron_common::api::external;
use omicron_uuid_kinds::{GenericUuid, MulticastGroupUuid};

use crate::db::true_or_cast_error::matches_sentinel;

// Sentinel strings for validation errors.
// These trigger a CAST error when validation fails, allowing us to decode
// the specific failure reason from the error message.
const GROUP_NOT_FOUND_SENTINEL: &str = "group-not-found";
const INSTANCE_NOT_FOUND_SENTINEL: &str = "instance-not-found";
const PROBE_NOT_FOUND_SENTINEL: &str = "probe-not-found";

/// The result of attaching an instance or probe to a multicast group.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AttachMemberResult {
    /// Full member record for this (group, parent) pair.
    pub member: MulticastGroupMember,
}

/// Errors from attaching an instance or probe to a multicast group.
#[derive(Debug)]
pub(crate) enum AttachMemberError {
    /// Multicast group doesn't exist or is being deleted
    GroupNotFound,
    /// Instance doesn't exist or has been deleted
    InstanceNotFound,
    /// Probe doesn't exist or has been deleted
    ProbeNotFound,
    /// Database constraint violation (unique index, etc.)
    ConstraintViolation(String),
    /// The group already has a member with this parent ID under another
    /// parent kind.
    ///
    /// Instance and probe IDs are both UUIDs, which makes this
    /// an internal inconsistency.
    ParentKindConflict { group_id: MulticastGroupUuid, parent: MemberParentRef },
    /// Other database error
    DatabaseError(DieselError),
}

impl AttachMemberError {
    /// Construct an [`AttachMemberError`] from a database error.
    ///
    /// This catches the sentinel errors that indicate validation failures
    /// (group, instance, or probe not found) as well as constraint violations.
    fn from_diesel(err: DieselError) -> Self {
        // Check for sentinel errors first
        let sentinels = [
            GROUP_NOT_FOUND_SENTINEL,
            INSTANCE_NOT_FOUND_SENTINEL,
            PROBE_NOT_FOUND_SENTINEL,
        ];
        if let Some(sentinel) = matches_sentinel(&err, &sentinels) {
            return match sentinel {
                GROUP_NOT_FOUND_SENTINEL => AttachMemberError::GroupNotFound,
                INSTANCE_NOT_FOUND_SENTINEL => {
                    AttachMemberError::InstanceNotFound
                }
                PROBE_NOT_FOUND_SENTINEL => AttachMemberError::ProbeNotFound,
                _ => unreachable!("Unknown sentinel: {sentinel}"),
            };
        }

        // Check for constraint violations
        if let DieselError::DatabaseError(kind, info) = &err {
            if matches!(
                kind,
                diesel::result::DatabaseErrorKind::UniqueViolation
            ) {
                return AttachMemberError::ConstraintViolation(
                    info.message().to_string(),
                );
            }
        }

        AttachMemberError::DatabaseError(err)
    }
}

impl From<AttachMemberError> for external::Error {
    fn from(err: AttachMemberError) -> Self {
        match err {
            AttachMemberError::GroupNotFound => {
                external::Error::invalid_request(
                    "Multicast group not found or is being deleted",
                )
            }
            AttachMemberError::InstanceNotFound => {
                external::Error::invalid_request(
                    "Instance does not exist or has been deleted",
                )
            }
            AttachMemberError::ProbeNotFound => {
                external::Error::invalid_request(
                    "Probe does not exist or has been deleted",
                )
            }
            AttachMemberError::ConstraintViolation(msg) => {
                external::Error::invalid_request(&format!(
                    "Constraint violation: {msg}"
                ))
            }
            AttachMemberError::ParentKindConflict { group_id, parent } => {
                external::Error::internal_error(&format!(
                    "multicast group {group_id} has a member with parent ID \
                     {}, expected a {:?} parent",
                    parent.as_untyped_uuid(),
                    parent.kind(),
                ))
            }
            AttachMemberError::DatabaseError(e) => {
                external::Error::internal_error(&format!(
                    "Database error: {e:?}"
                ))
            }
        }
    }
}

/// Atomically attach an instance or probe to a multicast group.
///
/// Source IPs handling:
/// - `None` → preserve existing source_ips on reactivation, empty for new inserts
/// - `Some([])` → clear source_ips (only valid for ASM addresses as SSM requires sources)
/// - `Some([a,b])` → set/replace with new source_ips
///
/// The address range determines SSM vs ASM mode. SSM addresses
/// (232/8, ff3x::/32) require sources and the app layer validates this before
/// calling.
#[must_use = "Queries must be executed"]
pub(crate) struct AttachMemberToGroupStatement {
    group_id: MulticastGroupUuid,
    parent: MemberParentRef,
    new_member_id: Uuid,
    time_created: DateTime<Utc>,
    time_modified: DateTime<Utc>,
    /// Whether (or not) to update `source_ips` on reactivation
    update_source_ips_on_reactivation: bool,
    /// Source IPs for INSERT operation
    source_ips_for_insert: Vec<IpNetwork>,
}

impl AttachMemberToGroupStatement {
    /// Create an attach statement.
    ///
    /// # Arguments
    ///
    /// - `group_id`: Multicast group to attach to
    /// - `parent`: Instance or probe being attached as member
    /// - `new_member_id`: UUID for new member row (if creating)
    /// - `source_ips`: Source IPs for filtering (`None` preserves existing on reactivation)
    ///
    /// CTEs atomically validate group is not in a "Deleting" state,
    /// that the parent exists, retrieve the current `sled_id` (from the VMM
    /// table for an instance or from the probe row for a probe), and then
    /// perform the upsert.
    pub fn new(
        group_id: MulticastGroupUuid,
        parent: MemberParentRef,
        new_member_id: Uuid,
        source_ips: Option<Vec<IpNetwork>>,
    ) -> Self {
        let now = Utc::now();
        Self {
            group_id,
            parent,
            new_member_id,
            time_created: now,
            time_modified: now,
            update_source_ips_on_reactivation: source_ips.is_some(),
            source_ips_for_insert: source_ips.unwrap_or_default(),
        }
    }

    /// Execute the statement and parse the result.
    pub async fn execute(
        self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
    ) -> Result<AttachMemberResult, AttachMemberError> {
        let (group_id, parent) = (self.group_id, self.parent);
        self.get_result_async::<MulticastGroupMember>(conn)
            .await
            .map_err(|err| match err {
                // On conflict, the upsert updates and returns the member only
                // if its parent kind matches the requested kind.
                DieselError::NotFound => {
                    AttachMemberError::ParentKindConflict { group_id, parent }
                }
                err => AttachMemberError::from_diesel(err),
            })
            .map(|member| AttachMemberResult { member })
    }
}

impl QueryId for AttachMemberToGroupStatement {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl Query for AttachMemberToGroupStatement {
    // Return type matches the MulticastGroupMember model directly
    type SqlType = <<MulticastGroupMember as diesel::Selectable<Pg>>::SelectExpression as diesel::Expression>::SqlType;
}

impl RunQueryDsl<DbConnection> for AttachMemberToGroupStatement {}

/// Generates SQL for atomic member attachment via CTEs.
///
/// CTEs validate group and parent exist (triggering sentinel errors on failure),
/// retrieve the parent's current sled_id, then perform the upsert
/// (handles insert, reactivation, and idempotent cases). ON CONFLICT DO UPDATE
/// only modifies "Left" rows of the same parent kind.
///
/// Prevents TOCTOU races by performing all validation and updates in one atomic
/// database operation.
impl AttachMemberToGroupStatement {
    /// Generates the `valid_group` CTE (checks group exists and is attachable).
    ///
    /// Returns id and multicast_ip for use in the member insert.
    /// Allows "Creating" and "Active" groups, but rejects "Deleting" groups.
    fn push_valid_group_cte<'a>(
        &'a self,
        mut out: AstPass<'_, 'a, Pg>,
    ) -> QueryResult<()> {
        use nexus_db_model::MulticastGroupState;
        out.push_sql(
            "SELECT id, multicast_ip FROM multicast_group WHERE id = ",
        );
        out.push_bind_param::<diesel::sql_types::Uuid, _>(
            self.group_id.as_untyped_uuid(),
        )?;
        out.push_sql(" AND state != ");
        out.push_sql(super::group_state_as_sql_literal(
            MulticastGroupState::Deleting,
        ));
        out.push_sql(" AND time_deleted IS NULL");
        Ok(())
    }

    /// Generates the `parent_sled` CTE for an instance or probe.
    ///
    /// The CTE returns one row with the parent ID and `sled_id` if the parent
    /// exists and is not deleted. For probes, `sled_id` comes from `probe.sled`.
    /// The `LEFT JOIN` on `instance.active_propolis_id` preserves the instance
    /// row when there is no active VMM, in which case `sled_id` is `NULL`.
    fn push_parent_sled_cte<'a>(
        &'a self,
        mut out: AstPass<'_, 'a, Pg>,
    ) -> QueryResult<()> {
        match &self.parent {
            MemberParentRef::Instance(instance_id) => {
                out.push_sql(
                    "SELECT instance.id, vmm.sled_id \
                     FROM instance \
                     LEFT JOIN vmm ON instance.active_propolis_id = vmm.id \
                     WHERE instance.id = ",
                );
                out.push_bind_param::<diesel::sql_types::Uuid, _>(
                    instance_id.as_untyped_uuid(),
                )?;
                out.push_sql(" AND instance.time_deleted IS NULL");
            }
            MemberParentRef::Probe(probe_id) => {
                out.push_sql(
                    "SELECT probe.id, probe.sled AS sled_id \
                     FROM probe \
                     WHERE probe.id = ",
                );
                out.push_bind_param::<diesel::sql_types::Uuid, _>(
                    probe_id.as_untyped_uuid(),
                )?;
                out.push_sql(" AND probe.time_deleted IS NULL");
            }
        }
        Ok(())
    }

    fn parent_not_found_sentinel(&self) -> &'static str {
        match self.parent {
            MemberParentRef::Instance(_) => INSTANCE_NOT_FOUND_SENTINEL,
            MemberParentRef::Probe(_) => PROBE_NOT_FOUND_SENTINEL,
        }
    }

    /// Generates the `validation` CTE that triggers sentinel errors on failure.
    ///
    /// Uses CAST to trigger a predictable error when validation fails:
    /// - If group not found → CAST('group-not-found' AS BOOL) fails
    /// - If the parent is not found → CAST('instance-not-found' AS BOOL) or
    ///   CAST('probe-not-found' AS BOOL) fails
    /// - If both valid → CAST('TRUE' AS BOOL) succeeds
    ///
    /// This follows the pattern used in `network_interface.rs` and `external_ip.rs`.
    fn push_validation_cte<'a>(
        &'a self,
        mut out: AstPass<'_, 'a, Pg>,
    ) -> QueryResult<()> {
        // SELECT CAST(
        //   CASE
        //     WHEN NOT EXISTS (SELECT 1 FROM parent_sled)
        //       THEN 'instance-not-found' (or 'probe-not-found')
        //     WHEN NOT EXISTS (SELECT 1 FROM valid_group) THEN 'group-not-found'
        //     ELSE 'TRUE'
        //   END AS BOOL
        // ) AS validated
        //
        // Parent is checked first to provide more those errors up front
        out.push_sql("SELECT CAST(CASE ");
        out.push_sql("WHEN NOT EXISTS (SELECT 1 FROM parent_sled) THEN '");
        out.push_sql(self.parent_not_found_sentinel());
        out.push_sql("' ");
        out.push_sql("WHEN NOT EXISTS (SELECT 1 FROM valid_group) THEN '");
        out.push_sql(GROUP_NOT_FOUND_SENTINEL);
        out.push_sql("' ");
        out.push_sql("ELSE 'TRUE' END AS BOOL) AS validated");
        Ok(())
    }

    /// Generates the `upserted_member` CTE (performs the upsert).
    ///
    /// SELECT joins with both `valid_group` and `parent_sled` CTEs to:
    /// 1. Ensure group exists and is attachable (FROM valid_group)
    /// 2. Retrieve group's multicast_ip (FROM valid_group)
    /// 3. Retrieve the parent's current sled_id (CROSS JOIN parent_sled)
    ///
    /// `ON CONFLICT` uses a partial unique index on members with
    /// `time_deleted IS NULL`.
    ///
    /// Source IPs handling on conflict:
    /// - If `update_source_ips_on_reactivation` → use EXCLUDED.source_ips
    /// - Otherwise → preserve existing
    fn push_upserted_member_cte<'a>(
        &'a self,
        mut out: AstPass<'_, 'a, Pg>,
    ) -> QueryResult<()> {
        // Column order matches schema: id, time_created, time_modified, time_deleted,
        // external_group_id, parent_id, sled_id, state, version_added, version_removed,
        // multicast_ip, source_ips, parent_kind
        out.push_sql(
            "INSERT INTO multicast_group_member (\
                 id, time_created, time_modified, external_group_id, \
                 parent_id, sled_id, state, multicast_ip, source_ips, \
                 parent_kind) SELECT ",
        );
        out.push_bind_param::<diesel::sql_types::Uuid, _>(&self.new_member_id)?;
        out.push_sql(", ");
        out.push_bind_param::<Timestamptz, _>(&self.time_created)?;
        out.push_sql(", ");
        out.push_bind_param::<Timestamptz, _>(&self.time_modified)?;
        out.push_sql(", ");
        out.push_bind_param::<diesel::sql_types::Uuid, _>(
            self.group_id.as_untyped_uuid(),
        )?;
        out.push_sql(", ");
        out.push_bind_param::<diesel::sql_types::Uuid, _>(
            self.parent.as_untyped_uuid(),
        )?;
        out.push_sql(", parent_sled.sled_id, ");
        out.push_sql(super::member_state_as_sql_literal(
            MulticastGroupMemberState::Joining,
        ));
        out.push_sql(", valid_group.multicast_ip, ");
        out.push_bind_param::<Array<diesel::sql_types::Inet>, _>(
            &self.source_ips_for_insert,
        )?;
        out.push_sql(", ");
        out.push_sql(super::member_parent_kind_as_sql_literal(
            self.parent.kind(),
        ));
        out.push_sql(" FROM valid_group CROSS JOIN parent_sled ");

        // ON CONFLICT: only update "Left" members, preserve other states
        out.push_sql("ON CONFLICT (external_group_id, parent_id) WHERE time_deleted IS NULL DO UPDATE SET state = CASE WHEN multicast_group_member.state = ");
        out.push_sql(super::member_state_as_sql_literal(
            MulticastGroupMemberState::Left,
        ));
        out.push_sql(" THEN ");
        out.push_sql(super::member_state_as_sql_literal(
            MulticastGroupMemberState::Joining,
        ));
        out.push_sql(" ELSE multicast_group_member.state END, sled_id = CASE WHEN multicast_group_member.state = ");
        out.push_sql(super::member_state_as_sql_literal(
            MulticastGroupMemberState::Left,
        ));
        out.push_sql(" THEN EXCLUDED.sled_id ELSE multicast_group_member.sled_id END, time_modified = CASE WHEN multicast_group_member.state = ");
        out.push_sql(super::member_state_as_sql_literal(
            MulticastGroupMemberState::Left,
        ));
        out.push_sql(" THEN EXCLUDED.time_modified ELSE multicast_group_member.time_modified END, time_deleted = CASE WHEN multicast_group_member.state = ");
        out.push_sql(super::member_state_as_sql_literal(
            MulticastGroupMemberState::Left,
        ));
        out.push_sql(" THEN NULL ELSE multicast_group_member.time_deleted END");

        // source_ips: update on reactivation only if caller provided source_ips
        out.push_sql(
            ", source_ips = CASE WHEN multicast_group_member.state = ",
        );
        out.push_sql(super::member_state_as_sql_literal(
            MulticastGroupMemberState::Left,
        ));
        out.push_sql(" THEN ");
        if self.update_source_ips_on_reactivation {
            // source_ips was provided → use the new value
            out.push_sql("EXCLUDED.source_ips");
        } else {
            // source_ips was `None` → preserve existing
            out.push_sql("multicast_group_member.source_ips");
        }
        out.push_sql(" ELSE multicast_group_member.source_ips END");
        out.push_sql(" WHERE multicast_group_member.parent_kind = ");
        out.push_sql(super::member_parent_kind_as_sql_literal(
            self.parent.kind(),
        ));

        // Return all columns so caller gets full member record
        // Column order must match schema: id, time_created, time_modified, time_deleted,
        // external_group_id, parent_id, sled_id, state, version_added, version_removed,
        // multicast_ip, source_ips, parent_kind
        out.push_sql(
            " RETURNING id, time_created, time_modified, time_deleted, \
             external_group_id, parent_id, sled_id, state, version_added, \
             version_removed, multicast_ip, source_ips, parent_kind",
        );
        Ok(())
    }

    /// Generates the final SELECT (returns member columns directly).
    fn push_final_select<'a>(
        &'a self,
        mut out: AstPass<'_, 'a, Pg>,
    ) -> QueryResult<()> {
        // Column order must match schema: id, time_created, time_modified, time_deleted,
        // external_group_id, parent_id, sled_id, state, version_added, version_removed,
        // multicast_ip, source_ips, parent_kind
        out.push_sql(
            "SELECT id, time_created, time_modified, time_deleted, \
             external_group_id, parent_id, sled_id, state, version_added, \
             version_removed, multicast_ip, source_ips, parent_kind \
             FROM upserted_member",
        );
        Ok(())
    }
}

impl QueryFragment<Pg> for AttachMemberToGroupStatement {
    fn walk_ast<'b>(&'b self, mut out: AstPass<'_, 'b, Pg>) -> QueryResult<()> {
        out.unsafe_to_cache_prepared();

        // CTE: Check if group exists and is active
        out.push_sql("WITH valid_group AS (");
        self.push_valid_group_cte(out.reborrow())?;
        out.push_sql("), ");

        // CTE: Validate the parent exists and get sled_id
        out.push_sql("parent_sled AS (");
        self.push_parent_sled_cte(out.reborrow())?;
        out.push_sql("), ");

        // CTE: Validation that triggers sentinel errors on failure
        out.push_sql("validation AS MATERIALIZED (");
        self.push_validation_cte(out.reborrow())?;
        out.push_sql("), ");

        // CTE: Upsert (INSERT or UPDATE of a row with the same parent kind)
        // This depends on validation CTE being evaluated first (MATERIALIZED ensures this)
        out.push_sql("upserted_member AS (");
        self.push_upserted_member_cte(out.reborrow())?;
        out.push_sql(") ");

        self.push_final_select(out.reborrow())?;

        Ok(())
    }
}
