// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods on Subnet Pools and External Subnets.

use crate::db::DataStore;
use crate::db::collection_attach::AttachError;
use crate::db::collection_attach::DatastoreAttachTarget as _;
use crate::db::collection_detach::DatastoreDetachTarget as _;
use crate::db::collection_detach::DetachError;
use crate::db::datastore::SQL_BATCH_SIZE;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use crate::db::queries::external_ip::SAFE_TO_ATTACH_INSTANCE_STATES;
use crate::db::queries::external_subnet::MAX_ATTACHED_SUBNETS_PER_INSTANCE;
use crate::db::queries::external_subnet::decode_delete_external_subnet_error;
use crate::db::queries::external_subnet::decode_insert_external_subnet_error;
use crate::db::queries::external_subnet::decode_unlink_subnet_pool_from_silo_result;
use crate::db::queries::external_subnet::delete_external_subnet_query;
use crate::db::queries::external_subnet::insert_external_subnet_query;
use crate::db::queries::external_subnet::insert_subnet_pool_member_query;
use crate::db::queries::external_subnet::link_subnet_pool_to_silo_query;
use crate::db::queries::external_subnet::unlink_subnet_pool_from_silo_query;
use crate::db::update_and_check::UpdateAndCheck as _;
use crate::db::update_and_check::UpdateStatus;
use async_bb8_diesel::AsyncRunQueryDsl as _;
use chrono::Utc;
use diesel::BoolExpressionMethods as _;
use diesel::ExpressionMethods as _;
use diesel::JoinOnDsl as _;
use diesel::NullableExpressionMethods as _;
use diesel::QueryDsl as _;
use diesel::SelectableHelper as _;
use diesel::define_sql_function;
use diesel::result::DatabaseErrorKind;
use diesel::result::Error as DieselError;
use diesel::sql_types::Double;
use diesel::sql_types::Nullable;
use dropshot::PaginationOrder;
use nexus_auth::authz;
use nexus_auth::authz::SUBNET_POOL_LIST;
use nexus_auth::context::OpContext;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_lookup::LookupPath;
use nexus_db_lookup::lookup;
use nexus_db_model::ExternalSubnet;
use nexus_db_model::ExternalSubnetIdentity;
use nexus_db_model::ExternalSubnetUpdate;
use nexus_db_model::Instance;
use nexus_db_model::IpAttachState;
use nexus_db_model::IpNet;
use nexus_db_model::IpVersion;
use nexus_db_model::Ipv6Addr;
use nexus_db_model::MacAddr;
use nexus_db_model::Name;
use nexus_db_model::NetworkInterfaceKind;
use nexus_db_model::SubnetPool;
use nexus_db_model::SubnetPoolMember;
use nexus_db_model::SubnetPoolSiloLink;
use nexus_db_model::SubnetPoolUpdate;
use nexus_db_model::Vni;
use nexus_db_model::to_db_typed_uuid;
use nexus_types::external_api::external_subnet::ExternalSubnetCreate;
use nexus_types::external_api::subnet_pool as subnet_pool_types;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::NameOrId;
use omicron_common::api::external::ResourceType;
use omicron_common::api::external::UpdateResult;
use omicron_common::api::external::http_pagination::PaginatedBy;
use omicron_common::api::internal::shared::AttachedSubnet;
use omicron_common::api::internal::shared::AttachedSubnetId;
use omicron_uuid_kinds::ExternalSubnetUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::InstanceUuid;
use omicron_uuid_kinds::PropolisUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SiloUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::SubnetPoolUuid;
use ref_cast::RefCast as _;
use uuid::Uuid;

// Helper containing database records across the several tables we need to join
// for all the attached subnet details.
#[derive(diesel::Queryable, diesel::Selectable)]
struct AttachedSubnetDetails {
    #[diesel(select_expression = nexus_db_schema::schema::external_subnet::id)]
    subnet_id: Uuid,
    #[diesel(select_expression = nexus_db_schema::schema::instance::id)]
    instance_id: Uuid,
    #[diesel(select_expression = nexus_db_schema::schema::sled::rack_id)]
    rack_id: Uuid,
    #[diesel(select_expression = nexus_db_schema::schema::sled::id)]
    sled_id: Uuid,
    #[diesel(select_expression = nexus_db_schema::schema::sled::ip)]
    sled_ip: Ipv6Addr,
    #[diesel(select_expression = nexus_db_schema::schema::vmm::id)]
    vmm_id: Uuid,
    #[diesel(select_expression = nexus_db_schema::schema::external_subnet::subnet)]
    ip_subnet: IpNet,
    #[diesel(select_expression = nexus_db_schema::schema::network_interface::mac)]
    mac: MacAddr,
    #[diesel(select_expression = nexus_db_schema::schema::vpc::vni)]
    vni: Vni,
}

impl From<AttachedSubnetDetails> for AttachedSubnet {
    fn from(value: AttachedSubnetDetails) -> Self {
        Self {
            rack_id: RackUuid::from_untyped_uuid(value.rack_id),
            sled_id: SledUuid::from_untyped_uuid(value.sled_id),
            sled_ip: value.sled_ip.into(),
            vmm_id: PropolisUuid::from_untyped_uuid(value.vmm_id),
            instance_id: InstanceUuid::from_untyped_uuid(value.instance_id),
            subnet_id: AttachedSubnetId::External(
                ExternalSubnetUuid::from_untyped_uuid(value.subnet_id),
            ),
            subnet: value.ip_subnet.into(),
            mac: value.mac.0,
            vni: value.vni.0,
        }
    }
}

// SQL expression for the number of addresses in a subnet.
// Diesel has no native inet function support, so this stays as
// a raw SQL fragment; everything else uses the DSL.
const SUBNET_SIZE_SQL: &str = "pow(2::FLOAT8, \
    (CASE WHEN family(subnet) = 4 THEN 32 ELSE 128 END \
    - masklen(subnet))::FLOAT8)";

#[derive(diesel::Queryable)]
pub struct SubnetPoolWithUtilization {
    pub subnet_pool: SubnetPool,
    pub capacity: f64,
    pub allocated: f64,
}

define_sql_function!(fn coalesce(x: Nullable<Double>, y: Double) -> Double);

impl DataStore {
    /// Lookup a Subnet Pool by name or ID.
    pub fn lookup_subnet_pool<'a>(
        &'a self,
        opctx: &'a OpContext,
        pool: &'a NameOrId,
    ) -> lookup::SubnetPool<'a> {
        match pool {
            NameOrId::Id(id) => {
                let id = SubnetPoolUuid::from_untyped_uuid(*id);
                LookupPath::new(opctx, self).subnet_pool_id(id)
            }
            NameOrId::Name(name) => LookupPath::new(opctx, self)
                .subnet_pool_name(name.clone().into()),
        }
    }

    /// List Subnet Pools, paginated by name or ID.
    pub async fn list_subnet_pools(
        &self,
        opctx: &OpContext,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<SubnetPool> {
        opctx.authorize(authz::Action::ListChildren, &SUBNET_POOL_LIST).await?;
        use nexus_db_schema::schema::subnet_pool::dsl;
        match pagparams {
            PaginatedBy::Id(by_id) => {
                paginated(dsl::subnet_pool, dsl::id, by_id)
            }
            PaginatedBy::Name(by_name) => paginated(
                dsl::subnet_pool,
                dsl::name,
                &by_name.map_name(|n| Name::ref_cast(n)),
            ),
        }
        .filter(dsl::time_deleted.is_null())
        .select(SubnetPool::as_select())
        .get_results_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// List Subnet Pools, paginated by name or ID, along with utilization.
    pub async fn list_subnet_pools_with_utilization(
        &self,
        opctx: &OpContext,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<SubnetPoolWithUtilization> {
        opctx.authorize(authz::Action::ListChildren, &SUBNET_POOL_LIST).await?;

        use diesel::dsl::{sql, sum};
        use diesel::sql_types::Double as SqlDouble;
        use nexus_db_schema::schema::external_subnet;
        use nexus_db_schema::schema::subnet_pool;
        use nexus_db_schema::schema::subnet_pool_member;

        match pagparams {
            PaginatedBy::Id(by_id) => paginated(
                subnet_pool::dsl::subnet_pool,
                subnet_pool::dsl::id,
                by_id,
            ),
            PaginatedBy::Name(by_name) => paginated(
                subnet_pool::dsl::subnet_pool,
                subnet_pool::dsl::name,
                &by_name.map_name(|n| Name::ref_cast(n)),
            ),
        }
        .filter(subnet_pool::dsl::time_deleted.is_null())
        .select((
            SubnetPool::as_select(),
            coalesce(
                subnet_pool_member::table
                    .filter(
                        subnet_pool_member::dsl::subnet_pool_id
                            .eq(subnet_pool::dsl::id),
                    )
                    .filter(subnet_pool_member::dsl::time_deleted.is_null())
                    .select(sum(sql::<SqlDouble>(SUBNET_SIZE_SQL)))
                    .single_value(),
                0.0,
            ),
            coalesce(
                external_subnet::table
                    .filter(
                        external_subnet::dsl::subnet_pool_id
                            .eq(subnet_pool::dsl::id),
                    )
                    .filter(external_subnet::dsl::time_deleted.is_null())
                    .select(sum(sql::<SqlDouble>(SUBNET_SIZE_SQL)))
                    .single_value(),
                0.0,
            ),
        ))
        .get_results_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Create a Subnet Pool.
    pub async fn create_subnet_pool(
        &self,
        opctx: &OpContext,
        params: subnet_pool_types::SubnetPoolCreate,
    ) -> CreateResult<SubnetPool> {
        opctx
            .authorize(authz::Action::CreateChild, &authz::SUBNET_POOL_LIST)
            .await?;
        use nexus_db_schema::schema::subnet_pool::dsl;
        let name = params.identity.name.to_string();
        let pool = SubnetPool::new(params.identity, params.ip_version.into());
        diesel::insert_into(dsl::subnet_pool)
            .values(pool)
            .on_conflict(dsl::id)
            .do_update()
            .set(dsl::time_modified.eq(dsl::time_modified))
            .returning(SubnetPool::as_returning())
            .get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::Conflict(ResourceType::SubnetPool, &name),
                )
            })
    }

    /// Delete a Subnet Pool.
    ///
    /// Deletion fails if there are any child pool members.
    pub async fn delete_subnet_pool(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        db_pool: &SubnetPool,
    ) -> DeleteResult {
        use nexus_db_schema::schema::subnet_pool::dsl as pool_dsl;
        use nexus_db_schema::schema::subnet_pool_member::dsl as member_dsl;
        use nexus_db_schema::schema::subnet_pool_silo_link;

        opctx.authorize(authz::Action::Delete, authz_pool).await?;

        // Look for any child external subnets.
        let pool_id = to_db_typed_uuid(authz_pool.id());
        let conn = self.pool_connection_authorized(opctx).await?;
        let has_children = diesel::dsl::select(diesel::dsl::exists(
            member_dsl::subnet_pool_member
                .filter(member_dsl::subnet_pool_id.eq(pool_id))
                .filter(member_dsl::time_deleted.is_null()),
        ))
        .get_result_async::<bool>(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if has_children {
            return Err(Error::invalid_request(
                "Cannot delete external subnet pool while it contains \
                members. Please delete all external subnet pool members first.",
            ));
        }

        // Conditionally delete the pool, checking the generation is the same.
        let n_deleted = diesel::update(
            pool_dsl::subnet_pool
                .filter(pool_dsl::id.eq(pool_id))
                .filter(pool_dsl::time_deleted.is_null())
                .filter(pool_dsl::rcgen.eq(db_pool.rcgen)),
        )
        .set(pool_dsl::time_deleted.eq(Some(Utc::now())))
        .execute_async(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if n_deleted != 1 {
            return Err(Error::invalid_request(
                "deletion failed due to concurrent modification",
            ));
        }

        // As with IP pools, deleting the pool should also remove any silo
        // links. Once the pool is deleted, these links are no longer useful.
        diesel::delete(subnet_pool_silo_link::table)
            .filter(subnet_pool_silo_link::subnet_pool_id.eq(pool_id))
            .execute_async(&*conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        Ok(())
    }

    /// Update metadata for a Subnet Pool.
    pub async fn update_subnet_pool(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        updates: SubnetPoolUpdate,
    ) -> UpdateResult<SubnetPool> {
        use nexus_db_schema::schema::subnet_pool::dsl;
        opctx.authorize(authz::Action::Modify, authz_pool).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        diesel::update(
            dsl::subnet_pool
                .find(to_db_typed_uuid(authz_pool.id()))
                .filter(dsl::time_deleted.is_null()),
        )
        .set(updates)
        .returning(SubnetPool::as_returning())
        .get_result_async(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Link a Subnet Pool to a Silo.
    pub async fn link_subnet_pool_to_silo(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        authz_silo: &authz::Silo,
        is_default: bool,
    ) -> CreateResult<SubnetPoolSiloLink> {
        opctx.authorize(authz::Action::Modify, authz_pool).await?;
        opctx.authorize(authz::Action::Modify, authz_silo).await?;
        link_subnet_pool_to_silo_query(
            authz_pool.id(),
            authz_silo.id(),
            is_default,
        )
        .get_result_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| match e {
            DieselError::DatabaseError(
                DatabaseErrorKind::UniqueViolation,
                ref info,
            ) if info.constraint_name() == Some("single_default_per_silo") => {
                Error::invalid_request(
                    "Silo already has a default subnet pool for this \
                    IP version. Link the pool as non-default, then \
                    make it the default, which will demote the \
                    existing one.",
                )
            }
            DieselError::DatabaseError(
                DatabaseErrorKind::UniqueViolation,
                _,
            ) => public_error_from_diesel(
                e,
                ErrorHandler::Conflict(
                    ResourceType::SubnetPoolSiloLink,
                    &format!(
                        "subnet_pool_id: {}, silo_id: {}",
                        authz_pool.id(),
                        authz_silo.id(),
                    ),
                ),
            ),
            DieselError::DatabaseError(
                DatabaseErrorKind::NotNullViolation,
                ref info,
            ) if info.message().contains("\"silo_id\"") => {
                Error::not_found_by_id(
                    ResourceType::Silo,
                    &authz_silo.id().into_untyped_uuid(),
                )
            }
            DieselError::DatabaseError(
                DatabaseErrorKind::NotNullViolation,
                ref info,
            ) if info.message().contains("\"subnet_pool_id\"") => {
                Error::not_found_by_id(
                    ResourceType::SubnetPool,
                    authz_pool.id().as_untyped_uuid(),
                )
            }
            _ => public_error_from_diesel(e, ErrorHandler::Server),
        })
    }

    /// Unlink a Subnet Pool from a Silo.
    pub async fn unlink_subnet_pool_from_silo(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        db_pool: &SubnetPool,
        authz_silo: &authz::Silo,
    ) -> DeleteResult {
        opctx.authorize(authz::Action::Modify, authz_pool).await?;
        opctx.authorize(authz::Action::Modify, authz_silo).await?;
        use nexus_db_schema::schema::external_subnet::dsl;
        use nexus_db_schema::schema::project::dsl as project_dsl;

        // Look for child external subnets in the silo, fail if any exist.
        let conn = self.pool_connection_authorized(opctx).await?;
        let has_children = diesel::dsl::select(diesel::dsl::exists(
            project_dsl::project
                .inner_join(
                    dsl::external_subnet
                        .on(dsl::project_id.eq(project_dsl::id)),
                )
                .filter(
                    project_dsl::silo_id.eq(to_db_typed_uuid(authz_silo.id())),
                )
                .filter(project_dsl::time_deleted.is_null())
                .filter(
                    dsl::subnet_pool_id.eq(to_db_typed_uuid(authz_pool.id())),
                )
                .filter(dsl::time_deleted.is_null()),
        ))
        .get_result_async::<bool>(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if has_children {
            return Err(Error::invalid_request(
                "Cannot unlink subnet pool from silo while there are \
                external subnets allocated from the pool. Delete the \
                subnets first, and try again.",
            ));
        }
        let result = unlink_subnet_pool_from_silo_query(
            authz_pool.id(),
            authz_silo.id(),
            db_pool.rcgen,
        )
        .execute_async(&*self.pool_connection_authorized(opctx).await?)
        .await;
        decode_unlink_subnet_pool_from_silo_result(
            result, authz_pool, authz_silo,
        )
    }

    /// Update the link between a Subnet Pool and Silo.
    ///
    /// When setting `is_default` to true, any existing default link for the
    /// same silo and IP version is demoted first, matching IP pool behavior.
    pub async fn update_subnet_pool_silo_link(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        authz_silo: &authz::Silo,
        is_default: bool,
    ) -> UpdateResult<SubnetPoolSiloLink> {
        opctx.authorize(authz::Action::Modify, authz_pool).await?;
        opctx.authorize(authz::Action::Modify, authz_silo).await?;
        use diesel::dsl::exists;
        use nexus_db_schema::schema::subnet_pool::dsl as pool_dsl;
        use nexus_db_schema::schema::subnet_pool_silo_link::dsl;
        let pool_id = to_db_typed_uuid(authz_pool.id());
        let silo_id = authz_silo.id();
        let conn = self.pool_connection_authorized(opctx).await?;

        if !is_default {
            // Simple case: just unset the default flag.
            return diesel::update(
                dsl::subnet_pool_silo_link
                    .filter(dsl::subnet_pool_id.eq(pool_id))
                    .filter(dsl::silo_id.eq(to_db_typed_uuid(silo_id)))
                    .filter(exists(
                        pool_dsl::subnet_pool
                            .filter(pool_dsl::id.eq(pool_id))
                            .filter(pool_dsl::time_deleted.is_null())
                            .select(pool_dsl::id),
                    )),
            )
            .set(dsl::is_default.eq(false))
            .returning(SubnetPoolSiloLink::as_returning())
            .get_result_async(&*conn)
            .await
            .map_err(|e| match e {
                DieselError::NotFound => LookupType::ByCompositeId(format!(
                    "subnet_pool_id: {}, silo_id: {}",
                    authz_pool.id(),
                    silo_id,
                ))
                .into_not_found(ResourceType::SubnetPoolSiloLink),
                e => public_error_from_diesel(e, ErrorHandler::Server),
            });
        }

        // Setting as default: demote any existing default for the same
        // (silo, ip_version), then promote this one.
        self.transaction_retry_wrapper("update_subnet_pool_silo_link")
            .transaction(&conn, |conn| {
                async move {
                    // Read this link to get its ip_version, and revalidate
                    // that the parent pool is still live. This is only
                    // possible during the narrow window in a concurrent pool
                    // delete after the pool has been soft-deleted but before
                    // its link rows have been removed.
                    let link = dsl::subnet_pool_silo_link
                        .inner_join(
                            pool_dsl::subnet_pool
                                .on(pool_dsl::id.eq(dsl::subnet_pool_id)),
                        )
                        .filter(dsl::subnet_pool_id.eq(pool_id))
                        .filter(dsl::silo_id.eq(to_db_typed_uuid(silo_id)))
                        .filter(pool_dsl::time_deleted.is_null())
                        .select(SubnetPoolSiloLink::as_select())
                        .get_result_async(&conn)
                        .await?;

                    // Already default — no-op.
                    if link.is_default {
                        return Ok(link);
                    }

                    // Demote any existing default for same (silo, version).
                    diesel::update(
                        dsl::subnet_pool_silo_link
                            .filter(dsl::silo_id.eq(to_db_typed_uuid(silo_id)))
                            .filter(dsl::ip_version.eq(link.ip_version))
                            .filter(dsl::is_default.eq(true)),
                    )
                    .set(dsl::is_default.eq(false))
                    .execute_async(&conn)
                    .await?;

                    // Promote this one.
                    diesel::update(
                        dsl::subnet_pool_silo_link
                            .filter(dsl::subnet_pool_id.eq(pool_id))
                            .filter(dsl::silo_id.eq(to_db_typed_uuid(silo_id))),
                    )
                    .set(dsl::is_default.eq(true))
                    .returning(SubnetPoolSiloLink::as_returning())
                    .get_result_async(&conn)
                    .await
                }
            })
            .await
            .map_err(|e| match e {
                DieselError::NotFound => LookupType::ByCompositeId(format!(
                    "subnet_pool_id: {}, silo_id: {}",
                    authz_pool.id(),
                    silo_id,
                ))
                .into_not_found(ResourceType::SubnetPoolSiloLink),
                e => public_error_from_diesel(e, ErrorHandler::Server),
            })
    }

    /// List silos linked to a subnet pool.
    pub async fn list_silos_linked_to_subnet_pool(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<SubnetPoolSiloLink> {
        opctx.authorize(authz::Action::ListChildren, authz_pool).await?;
        use nexus_db_schema::schema::silo;
        use nexus_db_schema::schema::subnet_pool;
        use nexus_db_schema::schema::subnet_pool_silo_link;
        paginated(
            subnet_pool_silo_link::table,
            subnet_pool_silo_link::silo_id,
            &pagparams,
        )
        .inner_join(subnet_pool::table)
        .inner_join(silo::table)
        .filter(
            subnet_pool_silo_link::subnet_pool_id
                .eq(to_db_typed_uuid(authz_pool.id())),
        )
        .filter(subnet_pool::time_deleted.is_null())
        .filter(silo::time_deleted.is_null())
        .select(SubnetPoolSiloLink::as_select())
        .get_results_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// List Subnet Pools linked to the given Silo.
    ///
    /// Returns (SubnetPool, SubnetPoolSiloLink) so we can know in the calling
    /// code whether the pool is default for the silo.
    pub async fn silo_subnet_pool_list(
        &self,
        opctx: &OpContext,
        authz_silo: &authz::Silo,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<(SubnetPool, SubnetPoolSiloLink)> {
        use nexus_db_schema::schema::subnet_pool;
        use nexus_db_schema::schema::subnet_pool_silo_link;

        match pagparams {
            PaginatedBy::Id(pagparams) => {
                paginated(subnet_pool::table, subnet_pool::id, pagparams)
            }
            PaginatedBy::Name(pagparams) => paginated(
                subnet_pool::table,
                subnet_pool::name,
                &pagparams.map_name(|n| Name::ref_cast(n)),
            ),
        }
        .inner_join(subnet_pool_silo_link::table)
        .filter(
            subnet_pool_silo_link::silo_id
                .eq(to_db_typed_uuid(authz_silo.id())),
        )
        .filter(subnet_pool::time_deleted.is_null())
        .select(<(SubnetPool, SubnetPoolSiloLink)>::as_select())
        .load_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Fetch a single Subnet Pool linked to the given Silo by name or ID.
    ///
    /// Returns 404 if the pool doesn't exist or isn't linked to the silo.
    pub async fn silo_subnet_pool_fetch(
        &self,
        opctx: &OpContext,
        authz_silo: &authz::Silo,
        pool: &NameOrId,
    ) -> LookupResult<(SubnetPool, SubnetPoolSiloLink)> {
        use nexus_db_schema::schema::subnet_pool;
        use nexus_db_schema::schema::subnet_pool_silo_link;

        let mut query = subnet_pool::table
            .inner_join(subnet_pool_silo_link::table)
            .filter(
                subnet_pool_silo_link::silo_id
                    .eq(to_db_typed_uuid(authz_silo.id())),
            )
            .filter(subnet_pool::time_deleted.is_null())
            .select(<(SubnetPool, SubnetPoolSiloLink)>::as_select())
            .into_boxed();

        match pool {
            NameOrId::Name(name) => {
                query = query.filter(subnet_pool::name.eq(name.to_string()));
            }
            NameOrId::Id(id) => {
                query = query.filter(subnet_pool::id.eq(*id));
            }
        }

        let lookup_type = match pool {
            NameOrId::Name(name) => LookupType::ByName(name.to_string()),
            NameOrId::Id(id) => LookupType::ById(*id),
        };

        query
            .first_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByLookup(
                        ResourceType::SubnetPool,
                        lookup_type,
                    ),
                )
            })
    }

    /// Add a new Subnet Pool Member.
    ///
    /// IP subnets must be unique across all Subnet Pool Members, in all pools.
    /// Any request to create a member with an overlapping IP subnet will fail.
    pub async fn add_subnet_pool_member(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        db_pool: &SubnetPool,
        params: &subnet_pool_types::SubnetPoolMemberAdd,
    ) -> CreateResult<SubnetPoolMember> {
        opctx.authorize(authz::Action::CreateChild, authz_pool).await?;

        // First check we're adding members of the same IP version.
        let pool_version = db_pool.ip_version;
        let member_version = match params.subnet {
            oxnet::IpNet::V4(_) => IpVersion::V4,
            oxnet::IpNet::V6(_) => IpVersion::V6,
        };
        if pool_version != member_version {
            return Err(Error::invalid_request(&format!(
                "Cannot add IP{} members to IP{} subnet pool",
                member_version, pool_version,
            )));
        }

        let member = SubnetPoolMember::new(params, authz_pool.id())?;
        insert_subnet_pool_member_query(&member)
            .get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| match e {
                DieselError::NotFound => Error::invalid_request(&format!(
                    "The IP subnet {} overlaps with an existing \
                    subnet pool member or IP pool range",
                    params.subnet,
                )),
                e => public_error_from_diesel(e, ErrorHandler::Server),
            })
    }

    /// List the members of a Subnet Pool, paginated by IP subnet.
    pub async fn list_subnet_pool_members(
        &self,
        opctx: &OpContext,
        pool: &authz::SubnetPool,
        pagparams: &DataPageParams<'_, nexus_db_model::IpNet>,
    ) -> ListResultVec<SubnetPoolMember> {
        use nexus_db_schema::schema::subnet_pool_member::dsl;
        opctx.authorize(authz::Action::ListChildren, pool).await?;
        paginated(dsl::subnet_pool_member, dsl::subnet, pagparams)
            .filter(dsl::subnet_pool_id.eq(to_db_typed_uuid(pool.id())))
            .filter(dsl::time_deleted.is_null())
            .select(SubnetPoolMember::as_select())
            .get_results_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Delete Subnet Pool Members by their subnet.
    ///
    /// This will fail if there are any oustanding External Subnets.
    pub async fn delete_subnet_pool_member(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
        subnet: IpNet,
    ) -> DeleteResult {
        use nexus_db_schema::schema::external_subnet::dsl as subnet_dsl;
        use nexus_db_schema::schema::subnet_pool_member::dsl as member_dsl;

        opctx.authorize(authz::Action::Modify, authz_pool).await?;

        // Fetch the pool member itself, if it exists.
        let conn = self.pool_connection_authorized(opctx).await?;
        let member = member_dsl::subnet_pool_member
            .filter(
                member_dsl::subnet_pool_id
                    .eq(to_db_typed_uuid(authz_pool.id())),
            )
            .filter(member_dsl::subnet.eq(subnet))
            .filter(member_dsl::time_deleted.is_null())
            .select(SubnetPoolMember::as_select())
            .get_result_async::<SubnetPoolMember>(&*conn)
            .await
            .map_err(|e| match e {
                DieselError::NotFound => Error::invalid_request(format!(
                    "A provided subnet pool member with \
                        subnet {subnet} does not exist",
                )),
                _ => public_error_from_diesel(e, ErrorHandler::Server),
            })?;

        // Look for any child external subnets allocated out of the pool member.
        let has_children = diesel::dsl::select(diesel::dsl::exists(
            subnet_dsl::external_subnet
                .filter(subnet_dsl::subnet_pool_member_id.eq(member.id))
                .filter(subnet_dsl::time_deleted.is_null()),
        ))
        .get_result_async::<bool>(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if has_children {
            return Err(Error::invalid_request(
                "Cannot delete external subnet pool member while it contains \
                external subnets. Please delete all external subnets first.",
            ));
        }

        // Conditionally delete the member, checking the generation is the same.
        let n_deleted = diesel::update(
            member_dsl::subnet_pool_member
                .filter(member_dsl::id.eq(member.id))
                .filter(member_dsl::time_deleted.is_null())
                .filter(member_dsl::rcgen.eq(member.rcgen())),
        )
        .set(member_dsl::time_deleted.eq(Utc::now()))
        .execute_async(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;
        if n_deleted != 1 {
            return Err(Error::invalid_request(
                "deletion failed due to concurrent modification",
            ));
        }
        Ok(())
    }

    // === Subnet Pool Utilization ===

    /// Return (allocated, capacity) as f64 address counts for a subnet pool.
    ///
    /// Both values are computed entirely in SQL using
    /// `SUM(pow(2, bits - prefix_len))` over the member and allocated subnet
    /// tables. Because CockroachDB cannot do 128-bit integer arithmetic on
    /// inet values, we use FLOAT8 (f64), which is also the type exposed in
    /// the API response. For IPv6 subnets this loses precision in the low
    /// bits, but the API already accepts that tradeoff.
    pub async fn subnet_pool_utilization(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
    ) -> Result<(f64, f64), Error> {
        use diesel::dsl::{sql, sum};
        use diesel::sql_types::Double as SqlDouble;
        use nexus_db_schema::schema::external_subnet;
        use nexus_db_schema::schema::subnet_pool_member;

        opctx.authorize(authz::Action::Read, authz_pool).await?;
        opctx.authorize(authz::Action::ListChildren, authz_pool).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        let pool_id = to_db_typed_uuid(authz_pool.id());

        let capacity_subq = subnet_pool_member::table
            .filter(subnet_pool_member::subnet_pool_id.eq(pool_id))
            .filter(subnet_pool_member::time_deleted.is_null())
            .select(sum(sql::<SqlDouble>(SUBNET_SIZE_SQL)))
            .single_value();

        let allocated_subq = external_subnet::table
            .filter(external_subnet::subnet_pool_id.eq(pool_id))
            .filter(external_subnet::time_deleted.is_null())
            .select(sum(sql::<SqlDouble>(SUBNET_SIZE_SQL)))
            .single_value();

        let (capacity, allocated) = diesel::select((
            coalesce(capacity_subq, 0.0),
            coalesce(allocated_subq, 0.0),
        ))
        .get_result_async::<(f64, f64)>(&*conn)
        .await
        .map_err(|e| match &e {
            DieselError::NotFound => public_error_from_diesel(
                e,
                ErrorHandler::NotFoundByResource(authz_pool),
            ),
            _ => public_error_from_diesel(e, ErrorHandler::Server),
        })?;

        Ok((allocated, capacity))
    }

    /// Return the total capacity (in addresses) of the provided Subnet Pool.
    #[cfg(test)]
    async fn subnet_pool_total_capacity(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
    ) -> Result<f64, Error> {
        let (_, capacity) =
            self.subnet_pool_utilization(opctx, authz_pool).await?;
        Ok(capacity)
    }

    /// Return the total number of allocated addresses in the provided Subnet
    /// Pool.
    #[cfg(test)]
    async fn subnet_pool_allocated_count(
        &self,
        opctx: &OpContext,
        authz_pool: &authz::SubnetPool,
    ) -> Result<f64, Error> {
        let (allocated, _) =
            self.subnet_pool_utilization(opctx, authz_pool).await?;
        Ok(allocated)
    }

    /// Create an External Subnet.
    pub async fn create_external_subnet(
        &self,
        opctx: &OpContext,
        silo_id: &SiloUuid,
        authz_project: &authz::Project,
        params: ExternalSubnetCreate,
    ) -> CreateResult<ExternalSubnet> {
        opctx.authorize(authz::Action::CreateChild, authz_project).await?;
        let ExternalSubnetCreate { identity, allocator } = params;
        let subnet_name = identity.name.to_string();
        let identity =
            ExternalSubnetIdentity::new(ExternalSubnetUuid::new_v4(), identity);
        insert_external_subnet_query(
            silo_id,
            &authz_project.id(),
            identity,
            &allocator,
        )
        .get_result_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| {
            decode_insert_external_subnet_error(
                e,
                silo_id,
                authz_project,
                &allocator,
                &subnet_name,
            )
        })
    }

    /// Update the metadata for an External Subnet.
    pub async fn update_external_subnet(
        &self,
        opctx: &OpContext,
        authz_subnet: &authz::ExternalSubnet,
        updates: ExternalSubnetUpdate,
    ) -> UpdateResult<ExternalSubnet> {
        use nexus_db_schema::schema::external_subnet::dsl;
        opctx.authorize(authz::Action::Modify, authz_subnet).await?;
        diesel::update(
            dsl::external_subnet
                .find(to_db_typed_uuid(authz_subnet.id()))
                .filter(dsl::time_deleted.is_null()),
        )
        .set(updates)
        .returning(ExternalSubnet::as_returning())
        .get_result_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Delete an External Subnet.
    ///
    /// External Subnets must be detached from an instance before they can be
    /// deleted.
    pub async fn delete_external_subnet(
        &self,
        opctx: &OpContext,
        authz_subnet: &authz::ExternalSubnet,
    ) -> DeleteResult {
        opctx.authorize(authz::Action::Delete, authz_subnet).await?;
        let id = authz_subnet.id().into_untyped_uuid();
        delete_external_subnet_query(&id)
            .execute_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(decode_delete_external_subnet_error)
            .and_then(|count| {
                if count == 0 {
                    Err(Error::not_found_by_id(
                        ResourceType::ExternalSubnet,
                        &id,
                    ))
                } else {
                    Ok(())
                }
            })
    }

    /// Fetch all external subnets attached to the provided instance.
    pub async fn instance_lookup_external_subnets(
        &self,
        opctx: &OpContext,
        authz_instance: &authz::Instance,
    ) -> ListResultVec<ExternalSubnet> {
        opctx.authorize(authz::Action::Read, authz_instance).await?;
        use nexus_db_schema::schema::external_subnet::dsl;
        dsl::external_subnet
            .filter(dsl::instance_id.eq(authz_instance.id()))
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::attach_state.eq(IpAttachState::Attached))
            .order_by(dsl::id)
            .select(ExternalSubnet::as_select())
            .get_results_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Detach all external subnets from an instance.
    ///
    /// IMPORTANT: This method should only be called from the instance_delete
    /// saga. It ignores the current state of the external subnet, and simply
    /// force-detaches it.
    pub async fn instance_detach_external_subnets(
        &self,
        opctx: &OpContext,
        instance_id: Uuid,
    ) -> Result<usize, Error> {
        use nexus_db_schema::schema::external_subnet::dsl;
        diesel::update(
            dsl::external_subnet
                .filter(dsl::instance_id.eq(instance_id))
                .filter(dsl::time_deleted.is_null())
                .filter(dsl::attach_state.eq(IpAttachState::Attached)),
        )
        .set((
            dsl::instance_id.eq(Option::<Uuid>::None),
            dsl::attach_state.eq(IpAttachState::Detached),
        ))
        .execute_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// List external subnets.
    pub async fn list_external_subnets(
        &self,
        opctx: &OpContext,
        authz_project: &authz::Project,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<ExternalSubnet> {
        opctx.authorize(authz::Action::ListChildren, authz_project).await?;
        use nexus_db_schema::schema::external_subnet::dsl;
        match pagparams {
            PaginatedBy::Id(by_id) => {
                paginated(dsl::external_subnet, dsl::id, by_id)
            }
            PaginatedBy::Name(by_name) => paginated(
                dsl::external_subnet,
                dsl::name,
                &by_name.map_name(|n| Name::ref_cast(n)),
            ),
        }
        .filter(dsl::project_id.eq(to_db_typed_uuid(authz_project.id())))
        .filter(dsl::time_deleted.is_null())
        .select(ExternalSubnet::as_select())
        .get_results_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Fetch the attached subnets, internal or external, to an instance.
    pub async fn instance_lookup_attached_subnets(
        &self,
        opctx: &OpContext,
        instance_id: InstanceUuid,
    ) -> ListResultVec<AttachedSubnet> {
        use nexus_db_schema::schema::external_subnet;
        use nexus_db_schema::schema::instance;
        use nexus_db_schema::schema::network_interface;
        use nexus_db_schema::schema::sled;
        use nexus_db_schema::schema::vmm;
        use nexus_db_schema::schema::vpc;
        use nexus_db_schema::schema::vpc_subnet;

        external_subnet::dsl::external_subnet
            .inner_join(
                instance::dsl::instance.on(instance::dsl::id
                    .nullable()
                    .eq(external_subnet::dsl::instance_id)),
            )
            .inner_join(vmm::dsl::vmm.on(
                vmm::dsl::id.nullable().eq(instance::dsl::active_propolis_id),
            ))
            .inner_join(sled::dsl::sled.on(vmm::dsl::sled_id.eq(sled::dsl::id)))
            .inner_join(
                network_interface::dsl::network_interface.on(
                    network_interface::dsl::kind
                        .eq(NetworkInterfaceKind::Instance)
                        .and(
                            network_interface::dsl::parent_id
                                .eq(instance::dsl::id),
                        )
                        .and(network_interface::dsl::is_primary.eq(true)),
                ),
            )
            .inner_join(
                vpc_subnet::dsl::vpc_subnet
                    .on(vpc_subnet::dsl::id
                        .eq(network_interface::dsl::subnet_id)),
            )
            .inner_join(
                vpc::dsl::vpc.on(vpc::dsl::id.eq(vpc_subnet::dsl::vpc_id)),
            )
            .filter(
                external_subnet::dsl::instance_id
                    .eq(to_db_typed_uuid(instance_id)),
            )
            .filter(external_subnet::dsl::time_deleted.is_null())
            .filter(
                external_subnet::dsl::attach_state.eq(IpAttachState::Attached),
            )
            .filter(instance::dsl::time_deleted.is_null())
            .filter(instance::dsl::id.eq(to_db_typed_uuid(instance_id)))
            .filter(network_interface::dsl::time_deleted.is_null())
            .filter(vpc_subnet::dsl::time_deleted.is_null())
            .filter(vpc::dsl::time_deleted.is_null())
            .select(AttachedSubnetDetails::as_select())
            .get_results_async::<AttachedSubnetDetails>(
                &*self.pool_connection_authorized(opctx).await?,
            )
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
            .map(|rows| rows.into_iter().map(Into::into).collect())
    }

    /// List all subnets attached to any Instance.
    ///
    /// In contrast to `instance_lookup_external_subnets`, this fetches all
    /// attached subnets (external or VPC), and joins it with the data needed to
    /// actually send those attachment details to other components, mostly
    /// Dendrite and, through the sled-agent, OPTE.
    ///
    /// This makes as many requests as needed, in pages, to get all the results.
    /// It can be useful in latency-insensitive contexts like background tasks.
    pub async fn list_all_attached_subnets_batched(
        &self,
        opctx: &OpContext,
    ) -> ListResultVec<AttachedSubnet> {
        let mut paginator =
            Paginator::new(SQL_BATCH_SIZE, PaginationOrder::Ascending);
        let mut results = Vec::new();
        while let Some(page) = paginator.next() {
            let mut attachments = self
                .list_attached_external_subnets(
                    opctx,
                    &page.current_pagparams(),
                )
                .await?;
            paginator = page.found_batch(&attachments, &|a| {
                let AttachedSubnetId::External(id) = a.subnet_id else {
                    unreachable!();
                };
                id
            });
            results.append(&mut attachments);
        }

        // TODO-completeness: We need to fetch the attached VPC Subnets here
        // too. See https://github.com/oxidecomputer/omicron/issues/9580.
        //
        // TODO: Parts of our code base assume that attached subnets are unique
        // per subnet (IpNet), but the return value of this function doesn't
        // indicate that. As of 2026-10-21, external subnets are unique in the
        // `external_subnet` table, so it would seem that data returned from
        // the database should uphold this invariant. But:
        //
        // * `list_attached_external_subnets` below has an inner join with
        //   `network_interface` to determine the primary NIC. The database
        //   does not prevent an instance from having two primary NICs, so
        //   it is possible that we get multiple `AttachedSubnet` entries for
        //   the same subnet and instance, each with a different MAC. (Since
        //   pagination is keyed on the external subnet ID, such duplicates
        //   that straddle a page boundary are silently dropped.) At the
        //   application layer, Nexus _does_ prevent an instance from having
        //   two primary NICs, so the risk is mostly theoretical, but ideally
        //   the database would enforce it.
        // * Issue #9580 (mentioned immediately above) would have us fetch
        //   attached VPC subnets, and there's no current database constraint
        //   against a VPC subnet being the same as an external subnet. Also,
        //   VPC subnets are only unique within a VPC, so it is legitimately
        //   possible for two instances in different VPCs to attach the same
        //   subnet.
        //
        // We should:
        //
        // * Make the primary-NIC join 1:1 with a database constraint (e.g., a
        //   partial unique index on `network_interface (parent_id) WHERE
        //   is_primary AND time_deleted IS NULL`). See
        //   https://github.com/oxidecomputer/omicron/issues/11568.
        // * As part of addressing #9580, figure out the correct uniqueness
        //   constraint for `shared::AttachedSubnet` (just the subnet?
        //   instance or VMM + subnet?), and express that in the IdOrdItem
        //   key.
        // * Return an `IdOrdMap` or similar of `shared::AttachedSubnet`s,
        //   thus expressing the uniqueness in the function signature.
        // * Within the scope of an instance, reject equal or overlapping
        //   subnets of any kind (external or VPC) at attach time with a clear
        //   error.
        Ok(results)
    }

    /// List a page of External Subnets that are attached to an instance.
    pub async fn list_attached_external_subnets(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, ExternalSubnetUuid>,
    ) -> ListResultVec<AttachedSubnet> {
        // This query JOINs a mass of tables together, since the external subnet
        // attachment information is quite scattered today.
        //
        // Specifically, we start with `external_subnet` and join
        //
        // - `instance`, to get the VMM record ...
        // - `vmm`, to get the sled ID ...
        // - `sled`, to get the sled underlay IP and rack ID ...
        // - `network_interface` to get the VPC Subnet ID ...
        // - `vpc_subnet` to get the VPC ID ...
        // - and `vpc` to get the VNI.
        use nexus_db_schema::schema::external_subnet;
        use nexus_db_schema::schema::instance;
        use nexus_db_schema::schema::network_interface;
        use nexus_db_schema::schema::sled;
        use nexus_db_schema::schema::vmm;
        use nexus_db_schema::schema::vpc;
        use nexus_db_schema::schema::vpc_subnet;

        paginated(
            external_subnet::dsl::external_subnet,
            external_subnet::dsl::id,
            &pagparams.map_name(|id| id.as_untyped_uuid()),
        )
        .inner_join(instance::dsl::instance.on(
            instance::dsl::id.nullable().eq(external_subnet::dsl::instance_id),
        ))
        .inner_join(
            vmm::dsl::vmm.on(vmm::dsl::id
                .nullable()
                .eq(instance::dsl::active_propolis_id)),
        )
        .inner_join(sled::dsl::sled.on(vmm::dsl::sled_id.eq(sled::dsl::id)))
        .inner_join(
            network_interface::dsl::network_interface.on(
                network_interface::dsl::kind
                    .eq(NetworkInterfaceKind::Instance)
                    .and(
                        network_interface::dsl::parent_id.eq(instance::dsl::id),
                    )
                    .and(network_interface::dsl::is_primary.eq(true)),
            ),
        )
        .inner_join(
            vpc_subnet::dsl::vpc_subnet
                .on(vpc_subnet::dsl::id.eq(network_interface::dsl::subnet_id)),
        )
        .inner_join(vpc::dsl::vpc.on(vpc::dsl::id.eq(vpc_subnet::dsl::vpc_id)))
        .filter(external_subnet::dsl::time_deleted.is_null())
        .filter(external_subnet::dsl::attach_state.eq(IpAttachState::Attached))
        .filter(instance::dsl::time_deleted.is_null())
        .filter(network_interface::dsl::time_deleted.is_null())
        .filter(vpc_subnet::dsl::time_deleted.is_null())
        .filter(vpc::dsl::time_deleted.is_null())
        .select(AttachedSubnetDetails::as_select())
        .get_results_async::<AttachedSubnetDetails>(
            &*self.pool_connection_authorized(opctx).await?,
        )
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
        .map(|rows| rows.into_iter().map(Into::into).collect())
    }

    /// Start attaching an external subnet to an instance.
    ///
    /// This marks the subnet as in the "attaching" state and sets the parent to
    /// the instance.
    ///
    /// If the attachment could not start, such as if the subnet was already
    /// attached to another instance, or the instance was in an invalid state,
    /// this returns an `Error`.
    pub async fn begin_attach_subnet(
        &self,
        opctx: &OpContext,
        authz_instance: &authz::Instance,
        authz_subnet: &authz::ExternalSubnet,
        ip_version: IpVersion,
    ) -> Result<ExternalSubnetBeginOpResult, Error> {
        use nexus_db_schema::schema::external_subnet::dsl;
        use nexus_db_schema::schema::instance::dsl as instance_dsl;
        use nexus_db_schema::schema::network_interface::dsl as nic_dsl;

        opctx.authorize(authz::Action::Modify, authz_instance).await?;
        opctx.authorize(authz::Action::Modify, authz_subnet).await?;

        // Only allow attachment if the instance has a primary NIC with the same
        // IP stack as the subnet being attached.
        let base_nic_query = nic_dsl::network_interface
            .into_boxed()
            .filter(nic_dsl::parent_id.eq(authz_instance.id()))
            .filter(nic_dsl::time_deleted.is_null())
            .filter(nic_dsl::is_primary.eq(true))
            .filter(nic_dsl::kind.eq(NetworkInterfaceKind::Instance));
        let has_matching_ip_stack = match ip_version {
            IpVersion::V4 => base_nic_query.select(nic_dsl::ip.is_not_null()),
            IpVersion::V6 => base_nic_query.select(nic_dsl::ipv6.is_not_null()),
        };

        // NOTE: We only allow attaching to instances that are fully stopped or
        // running. This is in contrast to Floating IPs, which can be attached
        // to a `starting` instance, because FIPs can be created at the time the
        // instance is created. We don't allow that today, but we should expand
        // this set of allowed states in the future if we add support.
        let query = Instance::attach_resource_with_update_condition(
            authz_instance.id(),
            authz_subnet.id().into_untyped_uuid(),
            instance_dsl::instance
                .into_boxed()
                .filter(
                    instance_dsl::state.eq_any(SAFE_TO_ATTACH_INSTANCE_STATES),
                )
                .filter(instance_dsl::migration_id.is_null()),
            dsl::external_subnet
                .into_boxed()
                .filter(dsl::attach_state.eq(IpAttachState::Detached))
                .filter(dsl::instance_id.is_null()),
            MAX_ATTACHED_SUBNETS_PER_INSTANCE,
            diesel::update(dsl::external_subnet).set((
                dsl::time_modified.eq(Utc::now()),
                dsl::instance_id.eq(Some(authz_instance.id())),
                dsl::attach_state.eq(IpAttachState::Attaching),
            )),
            has_matching_ip_stack,
        );
        query
            .attach_and_get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map(|(_instance, subnet)| ExternalSubnetBeginOpResult { subnet, do_saga: true })
            .or_else(|e| match e {
                AttachError::CollectionNotFound => {
                    Err(Error::not_found_by_id(
                        ResourceType::Instance,
                        &authz_instance.id(),
                    ))
                }
                AttachError::ResourceNotFound => {
                    Err(Error::not_found_by_id(
                        ResourceType::ExternalSubnet,
                        &authz_subnet.id().into_untyped_uuid(),
                    ))
                }
                AttachError::NoUpdate {
                    attached_count,
                    update_condition_satisfied,
                    resource,
                    collection
                } => {
                    let resource_instance_id = resource.instance_id.map(GenericUuid::into_untyped_uuid);
                    let instance_id = Some(authz_instance.id());
                    match resource.attach_state {
                        IpAttachState::Detached => {
                            // Subnet was detached which means some other error
                            // occurred. Fall through to detect it.
                        }
                        IpAttachState::Attached => {
                            if resource_instance_id == instance_id {
                                // We're already attached to this instance.
                                // Return the record, but we are already done
                                // with the attach saga here.
                                return Ok(ExternalSubnetBeginOpResult {
                                    subnet: resource,
                                    do_saga: false,
                                });
                            }
                            // We're attached to some _other_ instance.
                            return Err(Error::invalid_request(
                                "External subnets cannot be attached to \
                                one instance while still attached to another"
                            ));
                        }
                        IpAttachState::Attaching if resource_instance_id == instance_id => {
                            // The subnet is still being attached, e.g., the
                            // saga node for doing the attachment is running
                            // again. We need to continue the saga.
                            return Ok(ExternalSubnetBeginOpResult {
                                subnet: resource,
                                do_saga: true,
                            });
                        }
                        IpAttachState::Detaching | IpAttachState::Attaching => {
                            // This one is transient, and could be retried
                            // safely in the future, in either direction.
                            return Err(Error::unavail(
                                "The external subnet is in the process of \
                                attaching to or detaching from another \
                                instance."
                            ));
                        }
                    }

                    // Attempt during a migration.
                    if collection.migration_id.is_some() {
                        return Err(Error::unavail(
                            "Cannot attach a subnet while instance is migrating"
                        ));
                    }

                    // Instance is in a transitory state, e.g., starting.
                    if !SAFE_TO_ATTACH_INSTANCE_STATES
                        .contains(&collection.nexus_state)
                    {
                        return Err(Error::invalid_request(&format!(
                            "Cannot attach subnet to instance in {} state",
                            collection.nexus_state,
                        )));
                    }

                    // Too many subnets attached.
                    if attached_count >= i64::from(MAX_ATTACHED_SUBNETS_PER_INSTANCE) {
                        return Err(Error::invalid_request(&format!(
                            "An instance may not have more than \
                            {MAX_ATTACHED_SUBNETS_PER_INSTANCE} attached subnets"
                        )));
                    }

                    // Mismatched IP stack.
                    if !update_condition_satisfied {
                        return Err(Error::invalid_request(&format!(
                            "Cannot attach an IP{} external subnet to \
                            an instance that does not have a \
                            matching IP stack",
                            ip_version,
                        )));
                    }

                    Err(Error::internal_error("failed to attach subnet"))
                }
                AttachError::DatabaseError(e) => Err(public_error_from_diesel(e, ErrorHandler::Server))
            })
    }

    /// Start detaching a subnet from an instance.
    pub async fn begin_detach_subnet(
        &self,
        opctx: &OpContext,
        authz_instance: &authz::Instance,
        authz_subnet: &authz::ExternalSubnet,
    ) -> Result<ExternalSubnetBeginOpResult, Error> {
        use nexus_db_schema::schema::external_subnet::dsl;
        use nexus_db_schema::schema::instance::dsl as instance_dsl;

        opctx.authorize(authz::Action::Modify, authz_instance).await?;
        opctx.authorize(authz::Action::Modify, authz_subnet).await?;

        // NOTE: We only allow attaching to instances that are fully stopped or
        // running. This is in contrast to Floating IPs, which can be attached
        // to a `starting` instance, because FIPs can be created at the time the
        // instance is created. We don't allow that today, but we should expand
        // this set of allowed states in the future if we add support.
        let query = Instance::detach_resource(
            authz_instance.id(),
            authz_subnet.id().into_untyped_uuid(),
            instance_dsl::instance
                .into_boxed()
                .filter(
                    instance_dsl::state.eq_any(SAFE_TO_ATTACH_INSTANCE_STATES),
                )
                .filter(instance_dsl::migration_id.is_null()),
            dsl::external_subnet
                .into_boxed()
                .filter(dsl::attach_state.eq(IpAttachState::Attached))
                .filter(dsl::instance_id.eq(authz_instance.id())),
            diesel::update(dsl::external_subnet).set((
                dsl::time_modified.eq(Utc::now()),
                dsl::attach_state.eq(IpAttachState::Detaching),
            )),
        );
        query
            .detach_and_get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map(|subnet| ExternalSubnetBeginOpResult { subnet, do_saga: true })
            .or_else(|e| match e {
                DetachError::CollectionNotFound => {
                    Err(Error::not_found_by_id(
                        ResourceType::Instance,
                        &authz_instance.id(),
                    ))
                }
                DetachError::ResourceNotFound => {
                    Err(Error::not_found_by_id(
                        ResourceType::ExternalSubnet,
                        &authz_subnet.id().into_untyped_uuid(),
                    ))
                }
                DetachError::NoUpdate {
                    resource,
                    collection,
                } => {
                    let resource_instance_id = resource.instance_id.map(GenericUuid::into_untyped_uuid);
                    let instance_id = Some(authz_instance.id());
                    match resource.attach_state {
                        IpAttachState::Detached => {
                            // Subnet was already detached. Return success, but
                            // we don't need to run the saga.
                            return Ok(ExternalSubnetBeginOpResult {
                                subnet: resource,
                                do_saga: false,
                            });
                        }
                        IpAttachState::Detaching if resource_instance_id == instance_id => {
                            // Re-running the detach saga node again.
                            return Ok(ExternalSubnetBeginOpResult {
                                subnet: resource,
                                do_saga: true,
                            });
                        }
                        IpAttachState::Attached if resource_instance_id != instance_id => {
                            // Subnet is attached to some other instance.
                            return Err(Error::invalid_request(
                                "External subnet is not attached to the target instance"
                            ));
                        }
                        IpAttachState::Attached => {
                            // We're attached to this instance, which means some
                            // other precondition was violated. Fall through to
                            // detect it.
                        }
                        IpAttachState::Detaching | IpAttachState::Attaching => {
                            // This one is transient, and could be retried
                            // safely in the future, in either direction.
                            return Err(Error::unavail(
                                "The external subnet is in the process of \
                                attaching to or detaching from another \
                                instance."
                            ));
                        }
                    }

                    // Attempt during a migration.
                    if collection.migration_id.is_some() {
                        return Err(Error::unavail(
                            "Cannot detach a subnet while instance is migrating"
                        ));
                    }

                    // Instance is in a transitory state, e.g., starting.
                    if !SAFE_TO_ATTACH_INSTANCE_STATES
                        .contains(&collection.nexus_state)
                    {
                        return Err(Error::invalid_request(&format!(
                            "Cannot detach subnet from instance in {} state",
                            collection.nexus_state,
                        )));
                    }

                    Err(Error::internal_error("failed to detach subnet"))
                }
                DetachError::DatabaseError(e) => Err(public_error_from_diesel(e, ErrorHandler::Server))
            })
    }

    /// Move an external subnet from a transitional to final state.
    pub async fn external_subnet_complete_op(
        &self,
        opctx: &OpContext,
        id: ExternalSubnetUuid,
        from: IpAttachState,
        to: IpAttachState,
    ) -> Result<ExternalSubnetCompleteOpResult, Error> {
        use nexus_db_schema::schema::external_subnet::dsl;
        if !matches!(from, IpAttachState::Attaching | IpAttachState::Detaching)
        {
            return Err(Error::internal_error(&format!(
                "external subnet must be in a transitory state, not {from}"
            )));
        }
        if !matches!(to, IpAttachState::Attached | IpAttachState::Detached) {
            return Err(Error::internal_error(&format!(
                "external subnet must move to a final state, not {to}"
            )));
        }
        let initial_update = diesel::update(dsl::external_subnet)
            .filter(dsl::id.eq(to_db_typed_uuid(id)))
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::attach_state.eq(from));

        let now = Utc::now();
        let conn = self.pool_connection_authorized(opctx).await?;
        match (from, to) {
            // We're either:
            //
            // - Finalizing a detach operation, or
            // - undoing a later step in a failed attach saga.
            //
            // In either case, we can just set the values we need.
            (_, IpAttachState::Detached) => {
                let mut rows = initial_update
                    .set((
                        dsl::instance_id.eq(Option::<Uuid>::None),
                        dsl::time_modified.eq(now),
                        dsl::attach_state.eq(to),
                    ))
                    .returning(ExternalSubnet::as_returning())
                    .get_results_async(&*conn)
                    .await
                    .map_err(|e| {
                        public_error_from_diesel(e, ErrorHandler::Server)
                    })?;
                match rows.len() {
                    0 => Ok(ExternalSubnetCompleteOpResult::NoChanges),
                    1 => Ok(ExternalSubnetCompleteOpResult::Modified(
                        rows.pop().expect("just checked it has 1 element"),
                    )),
                    n => Err(Error::internal_error(&format!(
                        "In `external_subnet_complete_op` expected 0 or 1 \
                        rows to be modified, found {n}",
                    ))),
                }
            }
            // Finalizing the attachment.
            //
            // Subnets can't be deleted while they're still attached or
            // partially-attached to an instance. But the _instance_ can be
            // deleted in any state. Catch that edge case here, and fail with a
            // 500.
            (IpAttachState::Attaching, IpAttachState::Attached) => {
                initial_update
                    .set((dsl::time_modified.eq(now), dsl::attach_state.eq(to)))
                    .check_if_exists::<ExternalSubnet>(id.into_untyped_uuid())
                    .execute_and_check(&conn)
                    .await
                    .map_err(|e| {
                        public_error_from_diesel(e, ErrorHandler::Server)
                    })
                    .and_then(|r| match r.status {
                        UpdateStatus::Updated => Ok(
                            ExternalSubnetCompleteOpResult::Modified(r.found),
                        ),
                        UpdateStatus::NotUpdatedButExists
                            if r.found.attach_state
                                == IpAttachState::Detached
                                || r.found.instance_id.is_none() =>
                        {
                            Err(Error::internal_error(
                                "unwinding due to concurrent instance delete",
                            ))
                        }
                        UpdateStatus::NotUpdatedButExists => {
                            Ok(ExternalSubnetCompleteOpResult::NoChanges)
                        }
                    })
            }
            // Undoing a failed detach saga.
            (IpAttachState::Detaching, IpAttachState::Attached) => {
                let mut rows = initial_update
                    .set((dsl::time_modified.eq(now), dsl::attach_state.eq(to)))
                    .returning(ExternalSubnet::as_returning())
                    .get_results_async(&*conn)
                    .await
                    .map_err(|e| {
                        public_error_from_diesel(e, ErrorHandler::Server)
                    })?;
                match rows.len() {
                    0 => Ok(ExternalSubnetCompleteOpResult::NoChanges),
                    1 => Ok(ExternalSubnetCompleteOpResult::Modified(
                        rows.pop().expect("just checked it has 1 element"),
                    )),
                    n => Err(Error::internal_error(&format!(
                        "In `external_subnet_complete_op` expected 0 or 1 \
                        rows to be modified, found {n}",
                    ))),
                }
            }
            (_, _) => {
                return Err(Error::internal_error(&format!(
                    "Invalid set of states in external_subnet_complete_op: \
                from={from:#?}, to={to:#?}"
                )));
            }
        }
    }
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct ExternalSubnetBeginOpResult {
    pub subnet: ExternalSubnet,
    pub do_saga: bool,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub enum ExternalSubnetCompleteOpResult {
    Modified(ExternalSubnet),
    NoChanges,
}

#[cfg(test)]
mod tests {
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::queries::external_subnet::MULTIPLE_LINKED_DEFAULT_POOLS_ERR_MSG;
    use crate::db::queries::external_subnet::NO_LINKED_DEFAULT_POOL_ERR_MSG;
    use crate::db::queries::external_subnet::NO_LINKED_POOL_CONTAINS_SUBNET_ERR_MSG;
    use crate::db::queries::external_subnet::SUBNET_OVERLAPS_EXISTING_ERR_MSG;
    use assert_matches::assert_matches;
    use async_bb8_diesel::AsyncRunQueryDsl as _;
    use chrono::Utc;
    use diesel::ExpressionMethods as _;
    use diesel::QueryDsl as _;
    use diesel::SelectableHelper as _;
    use dropshot::PaginationOrder;
    use dropshot::test_util::LogContext;
    use nexus_auth::authz;
    use nexus_db_lookup::LookupPath;
    use nexus_db_model::IpAttachState;
    use nexus_db_model::IpPool;
    use nexus_db_model::IpPoolAssignment;
    use nexus_db_model::Name;
    use nexus_db_model::Project;
    use nexus_db_model::SubnetPool;
    use nexus_db_model::SubnetPoolMember;
    use nexus_db_model::SubnetPoolSiloLink;
    use nexus_db_model::SubnetPoolUpdate;
    use nexus_db_model::to_db_typed_uuid;
    use nexus_types::external_api::external_subnet::ExternalSubnetAllocator;
    use nexus_types::external_api::external_subnet::ExternalSubnetCreate;
    use nexus_types::external_api::ip_pool::PoolSelector;
    use nexus_types::external_api::project::ProjectCreate;
    use nexus_types::external_api::subnet_pool::SubnetPoolCreate;
    use nexus_types::external_api::subnet_pool::SubnetPoolMemberAdd;
    use nexus_types::identity::Resource;
    use nexus_types::silo::DEFAULT_SILO_ID;
    use omicron_common::address::IpRange;
    use omicron_common::address::IpVersion;
    use omicron_common::address::Ipv6Range;
    use omicron_common::api::external::DataPageParams;
    use omicron_common::api::external::Error;
    use omicron_common::api::external::IdentityMetadataCreateParams;
    use omicron_common::api::external::LookupType;
    use omicron_common::api::external::Name as ExternalName;
    use omicron_common::api::external::NameOrId;
    use omicron_common::api::external::ResourceType;
    use omicron_common::api::external::http_pagination::PaginatedBy;
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::ExternalSubnetUuid;
    use omicron_uuid_kinds::GenericUuid;
    use oxnet::IpNet;
    use oxnet::Ipv6Net;
    use rand::Rng;
    use rand::distr::Distribution;
    use rand::distr::StandardUniform;
    use rand::distr::Uniform;
    use rand::rng;
    use rand::rngs::ThreadRng;
    use rand::seq::IteratorRandom as _;
    use std::collections::BTreeMap;
    use std::net::Ipv6Addr;
    use strum::EnumCount;
    use strum::FromRepr;

    #[tokio::test]
    async fn basic_subnet_pool_crud() {
        let logctx = dev::test_setup_log("basic_subnet_pool_crud");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Start with no pools.
        let pagparams = PaginatedBy::Id(DataPageParams {
            marker: None,
            direction: PaginationOrder::Ascending,
            limit: 100.try_into().unwrap(),
        });
        assert!(
            datastore
                .list_subnet_pools(opctx, &pagparams)
                .await
                .expect("able to list external subnet pools")
                .is_empty(),
            "Should be no external subnet pools yet"
        );

        // Create a pool, basic sanity checks.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        assert_eq!(pool.identity.name.as_str(), "my-pool");
        assert_eq!(pool.identity.time_created, pool.identity.time_modified);
        assert!(pool.identity.time_deleted.is_none());
        assert_eq!(pool.ip_version, IpVersion::V4.into());

        // Creating a duplicate pool should fail with ObjectAlreadyExists.
        let duplicate_params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let err = datastore
            .create_subnet_pool(opctx, duplicate_params)
            .await
            .expect_err("creating a duplicate subnet pool should fail");
        assert!(
            matches!(
                &err,
                Error::ObjectAlreadyExists {
                    type_name: ResourceType::SubnetPool,
                    ..
                }
            ),
            "expected ObjectAlreadyExists, got: {err:?}"
        );

        let by_id = NameOrId::Id(pool.identity.id.into_untyped_uuid());
        let (authz_pool, db_pool) = datastore
            .lookup_subnet_pool(opctx, &by_id)
            .fetch()
            .await
            .expect("able to look up subnet pool by id");
        assert_eq!(pool, db_pool);

        let pools = datastore
            .list_subnet_pools(opctx, &pagparams)
            .await
            .expect("able to list external subnet pools");
        assert_eq!(pools.len(), 1);
        assert_eq!(&pool, &pools[0]);

        // Update
        let updates = SubnetPoolUpdate {
            name: Some(Name("new-name".parse().unwrap())),
            description: None,
            time_modified: Utc::now(),
        };
        let _ = datastore
            .update_subnet_pool(opctx, &authz_pool, updates)
            .await
            .expect("able to update subnet pool");
        let (_, new_db_pool) = datastore
            .lookup_subnet_pool(opctx, &by_id)
            .fetch()
            .await
            .expect("able to look up subnet pool by id");
        assert_eq!(new_db_pool.identity.id, pool.identity.id);
        assert_eq!(
            new_db_pool.identity.time_created,
            pool.identity.time_created
        );
        assert_eq!(new_db_pool.identity.name.as_str(), "new-name");

        // Delete
        datastore
            .delete_subnet_pool(opctx, &authz_pool, &new_db_pool)
            .await
            .expect("should be able to delete pool");
        assert!(
            datastore
                .list_subnet_pools(opctx, &pagparams)
                .await
                .expect("able to list external subnet pools")
                .is_empty(),
            "Should be no external subnet pools after deleting all"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_delete_subnet_pool_with_outstanding_members() {
        let logctx = dev::test_setup_log(
            "cannot_delete_subnet_pool_with_outstanding_members",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, add a member
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let pool_id = NameOrId::Id(pool.identity.id.into_untyped_uuid());

        // Re-fetch to get the authz object
        let (authz_pool, db_pool) = datastore
            .lookup_subnet_pool(opctx, &pool_id)
            .fetch()
            .await
            .expect("able to lookup subnet pool we just made");

        let subnet = IpNet::V4("10.0.0.0/16".parse().unwrap());
        let params = SubnetPoolMemberAdd {
            subnet,
            min_prefix_length: Some(16),
            max_prefix_length: Some(24),
        };
        let member = datastore
            .add_subnet_pool_member(opctx, &authz_pool, &db_pool, &params)
            .await
            .expect("able to create subnet pool member");

        let err = datastore
            .delete_subnet_pool(opctx, &authz_pool, &db_pool)
            .await
            .expect_err("failure to delete pool with outstanding members");
        let Error::InvalidRequest { message } = &err else {
            panic!("expected a NotFound error, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "Cannot delete external subnet pool while it contains \
            members. Please delete all external subnet pool members first."
        );

        // Delete it, and now confirm we can delete the pool.
        datastore
            .delete_subnet_pool_member(opctx, &authz_pool, member.subnet)
            .await
            .expect("able to delete pool member");

        // A little silly, but we need to look this up again for the delete
        // call.
        let (authz_pool, db_pool) = datastore
            .lookup_subnet_pool(opctx, &pool_id)
            .fetch()
            .await
            .expect("able to lookup subnet pool we just made");
        datastore
            .delete_subnet_pool(opctx, &authz_pool, &db_pool)
            .await
            .expect("able to delete subnet pool after deleting all members");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn deleting_subnet_pool_removes_silo_links() {
        use nexus_db_schema::schema::subnet_pool_silo_link;

        let logctx =
            dev::test_setup_log("deleting_subnet_pool_removes_silo_links");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let pool_id = NameOrId::Id(pool.identity.id.into_untyped_uuid());

        let (authz_pool, _db_pool) = datastore
            .lookup_subnet_pool(opctx, &pool_id)
            .fetch()
            .await
            .expect("able to lookup subnet pool we just made");

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, false)
            .await
            .expect("able to link pool to silo");

        let conn = datastore.pool_connection_authorized(opctx).await.unwrap();
        let links: Vec<SubnetPoolSiloLink> = subnet_pool_silo_link::table
            .filter(
                subnet_pool_silo_link::subnet_pool_id
                    .eq(to_db_typed_uuid(authz_pool.id())),
            )
            .select(SubnetPoolSiloLink::as_select())
            .load_async(&*conn)
            .await
            .expect("should list links for pool before deletion");
        assert_eq!(links.len(), 1);

        // Re-fetch the pool after linking because that increments its rcgen.
        let (authz_pool, db_pool) = datastore
            .lookup_subnet_pool(opctx, &pool_id)
            .fetch()
            .await
            .expect("able to lookup subnet pool after linking");
        datastore
            .delete_subnet_pool(opctx, &authz_pool, &db_pool)
            .await
            .expect("able to delete subnet pool");

        let conn = datastore.pool_connection_authorized(opctx).await.unwrap();
        let links: Vec<SubnetPoolSiloLink> = subnet_pool_silo_link::table
            .filter(
                subnet_pool_silo_link::subnet_pool_id
                    .eq(to_db_typed_uuid(authz_pool.id())),
            )
            .select(SubnetPoolSiloLink::as_select())
            .load_async(&*conn)
            .await
            .expect("should query links after deletion");
        assert!(links.is_empty(), "expected pool links to be deleted");

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_insert_subnet_pool_member_with_overlapping_ip_subnet() {
        let logctx = dev::test_setup_log(
            "cannot_insert_subnet_pool_member_with_overlapping_ip_subnet",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, add a member
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let pool_id = NameOrId::Id(pool.identity.id.into_untyped_uuid());

        // Re-fetch to get the authz object
        let (authz_pool, db_pool) = datastore
            .lookup_subnet_pool(opctx, &pool_id)
            .fetch()
            .await
            .expect("able to lookup subnet pool we just made");

        let subnet = IpNet::V4("10.1.0.0/16".parse().unwrap());
        let params = SubnetPoolMemberAdd {
            subnet,
            min_prefix_length: Some(16),
            max_prefix_length: Some(24),
        };
        let _member = datastore
            .add_subnet_pool_member(opctx, &authz_pool, &db_pool, &params)
            .await
            .expect("able to create subnet pool member");

        // Try to add member with overlapping subnet.
        let subnet = IpNet::V4("10.1.1.0/24".parse().unwrap());
        let params = SubnetPoolMemberAdd {
            subnet,
            min_prefix_length: Some(24),
            max_prefix_length: Some(26),
        };
        let err = datastore
            .add_subnet_pool_member(opctx, &authz_pool, &db_pool, &params)
            .await
            .expect_err("failure to create overlapping subnet member");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected invalid request, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "The IP subnet 10.1.1.0/24 overlaps with an existing \
            subnet pool member or IP pool range"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn can_link_subnet_pool_to_silo() {
        usdt::register_probes().unwrap();

        let logctx = dev::test_setup_log("can_link_subnet_pool_to_silo");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, link it to the default silo
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            pool.identity.id.into(),
            LookupType::ById(pool.identity.id.into_untyped_uuid()),
        );

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );

        let _link = datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("able to link pool to silo");

        // Should fail to link a second time.
        let err = datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect_err("able to link pool to silo");
        assert_matches!(err, Error::ObjectAlreadyExists { .. });

        // Linking another default of the same IP version should fail.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-new-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let new_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let new_authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            new_pool.identity.id.into(),
            LookupType::ById(new_pool.identity.id.into_untyped_uuid()),
        );
        let err = datastore
            .link_subnet_pool_to_silo(opctx, &new_authz_pool, &authz_silo, true)
            .await
            .expect_err("linking second default should fail");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected invalid request, found: {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "Silo already has a default subnet pool for this \
            IP version. Link the pool as non-default, then \
            make it the default, which will demote the \
            existing one."
        );

        // Now unlink the first, and we should be able to link the second as a
        // default. Note we have to fetch the pool again, since we have bumped
        // the rcgen by doing the above link.
        let (authz_pool, pool) = datastore
            .lookup_subnet_pool(
                opctx,
                &NameOrId::Id(pool.id().into_untyped_uuid()),
            )
            .fetch()
            .await
            .unwrap();
        let _ = datastore
            .unlink_subnet_pool_from_silo(
                opctx,
                &authz_pool,
                &pool,
                &authz_silo,
            )
            .await
            .expect("able to unlink pool from silo");
        let _ = datastore
            .link_subnet_pool_to_silo(opctx, &new_authz_pool, &authz_silo, true)
            .await
            .expect("able to link pool to silo after unlinking other");

        // Now we could re-link the first, as long as it's not the default.
        let _ = datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, false)
            .await
            .expect("able to link second non-defult pool to silo");

        // We can also change the default via update, which demotes the
        // current default. Right now new_authz_pool is default and
        // authz_pool is non-default; promote authz_pool.
        let link = datastore
            .update_subnet_pool_silo_link(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("update to default should demote the other");
        assert!(link.is_default);

        // Verify the old default was actually demoted.
        let demoted_links = datastore
            .list_silos_linked_to_subnet_pool(
                opctx,
                &new_authz_pool,
                &DataPageParams {
                    marker: None,
                    direction: PaginationOrder::Ascending,
                    limit: 100.try_into().unwrap(),
                },
            )
            .await
            .expect("should list links for demoted pool");
        assert_eq!(demoted_links.len(), 1);
        assert!(!demoted_links[0].is_default);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_link_subnet_pool_to_deleted_silo() {
        let logctx =
            dev::test_setup_log("cannot_link_subnet_pool_to_deleted_silo");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, link it to the default silo
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            pool.identity.id.into(),
            LookupType::ById(pool.identity.id.into_untyped_uuid()),
        );

        // Delete the silo directly, so we don't have to mess with the DNS
        // infrastructure.
        {
            use nexus_db_schema::schema::silo::dsl;
            diesel::update(
                dsl::silo.filter(dsl::id.eq(to_db_typed_uuid(DEFAULT_SILO_ID))),
            )
            .set(dsl::time_deleted.eq(Utc::now()))
            .execute_async(
                &*datastore.pool_connection_authorized(opctx).await.unwrap(),
            )
            .await
            .unwrap();
        }

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        let err = datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect_err("should fail to link pool to deleted silo");
        let Error::ObjectNotFound { type_name: ResourceType::Silo, .. } = &err
        else {
            panic!("Expected ObjectNotFound, found {err:#?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_link_deleted_subnet_pool_to_silo() {
        let logctx =
            dev::test_setup_log("cannot_link_deleted_subnet_pool_to_silo");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, link it to the default silo
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            pool.identity.id.into(),
            LookupType::ById(pool.identity.id.into_untyped_uuid()),
        );

        // Delete the subnet pool directly
        {
            use nexus_db_schema::schema::subnet_pool::dsl;
            diesel::update(
                dsl::subnet_pool
                    .filter(dsl::id.eq(pool.id().into_untyped_uuid())),
            )
            .set(dsl::time_deleted.eq(Utc::now()))
            .execute_async(
                &*datastore.pool_connection_authorized(opctx).await.unwrap(),
            )
            .await
            .unwrap();
        }

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        let err = datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect_err("should fail to link deleted pool to silo");
        let Error::ObjectNotFound {
            type_name: ResourceType::SubnetPool, ..
        } = &err
        else {
            panic!("Expected NotFound, found {err:#?}");
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn deleted_silo_does_not_appear_in_subnet_pool_silo_list() {
        use nexus_db_schema::schema::silo::dsl as silo_dsl;

        let logctx = dev::test_setup_log(
            "deleted_silo_does_not_appear_in_subnet_pool_silo_list",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );
        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );

        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, false)
            .await
            .expect("able to link pool to default silo");

        let links = datastore
            .list_silos_linked_to_subnet_pool(
                opctx,
                &authz_pool,
                &DataPageParams {
                    marker: None,
                    direction: PaginationOrder::Ascending,
                    limit: 100.try_into().unwrap(),
                },
            )
            .await
            .expect("able to list silos for pool before silo delete");
        assert_eq!(links.len(), 1);

        let c = diesel::update(
            silo_dsl::silo.find(to_db_typed_uuid(DEFAULT_SILO_ID)),
        )
        .set(silo_dsl::time_deleted.eq(Utc::now()))
        .execute_async(
            &*datastore.pool_connection_authorized(opctx).await.unwrap(),
        )
        .await
        .expect("should be able to soft-delete silo");
        assert_eq!(c, 1, "should have deleted something");

        let links = datastore
            .list_silos_linked_to_subnet_pool(
                opctx,
                &authz_pool,
                &DataPageParams {
                    marker: None,
                    direction: PaginationOrder::Ascending,
                    limit: 100.try_into().unwrap(),
                },
            )
            .await
            .expect("able to list silos for pool after silo delete");
        assert!(
            links.is_empty(),
            "deleted silo should not appear in subnet pool silo list"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    struct Context {
        logctx: LogContext,
        db: TestDatabase,
        db_pool: SubnetPool,
        authz_pool: authz::SubnetPool,
        members: Vec<SubnetPoolMember>,
        authz_silo: authz::Silo,
        authz_project: authz::Project,
    }

    async fn setup_external_subnet_test(test_name: &str) -> Context {
        let logctx = dev::test_setup_log(test_name);
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, link it to the default silo
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V6,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );
        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("able to link pool to default silo");

        // Create a few pool members in the pool.
        let subnets = &[
            "2001:db8:1::/48".parse().unwrap(),
            "2001:db8:2::/48".parse().unwrap(),
            "2001:db8:3::/48".parse().unwrap(),
        ];
        let mut members = Vec::with_capacity(subnets.len());
        for subnet in subnets.iter().copied() {
            let member = datastore
                .add_subnet_pool_member(
                    opctx,
                    &authz_pool,
                    &db_pool,
                    &SubnetPoolMemberAdd {
                        subnet,
                        min_prefix_length: Some(48),
                        max_prefix_length: Some(64),
                    },
                )
                .await
                .expect("able to create subnet pool member");
            members.push(member);
        }

        // Create a dummy project. This doesn't have all the details we normally
        // need, like default VPC or VPC Subnets, but it has enough to test the
        // below methods.
        let (authz_project, _db_project) = db
            .datastore()
            .project_create(
                db.opctx(),
                Project::new(
                    DEFAULT_SILO_ID,
                    ProjectCreate {
                        identity: IdentityMetadataCreateParams {
                            name: "my-project".parse().unwrap(),
                            description: String::new(),
                        },
                        defaults: None,
                    },
                ),
            )
            .await
            .expect("able to create a project");

        // Refetch the pool. We've bumped the generation a few times with the
        // above operations.
        let (authz_pool, db_pool) = datastore
            .lookup_subnet_pool(
                db.opctx(),
                &authz_pool.id().into_untyped_uuid().into(),
            )
            .fetch()
            .await
            .unwrap();

        Context {
            logctx,
            db,
            db_pool,
            authz_pool,
            members,
            authz_silo,
            authz_project,
        }
    }

    #[tokio::test]
    async fn cannot_unlink_subnet_pool_with_external_subnets_in_silo() {
        let context = setup_external_subnet_test(
            "cannot_unlink_subnet_pool_with_external_subnets_in_silo",
        )
        .await;
        let ip_subnet = "2001:db8:1::/64".parse().unwrap();
        let _ = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: ip_subnet,
                    },
                },
            )
            .await
            .expect("able to insert subnet explicitly from IP subnet");

        // Now, we should fail to unlink the pool from the silo.
        let err = context
            .db
            .datastore()
            .unlink_subnet_pool_from_silo(
                context.db.opctx(),
                &context.authz_pool,
                &context.db_pool,
                &context.authz_silo,
            )
            .await
            .expect_err("should fail to unlink");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found: {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "Cannot unlink subnet pool from silo while there are \
            external subnets allocated from the pool. Delete the \
            subnets first, and try again.",
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn can_insert_external_subnet_from_explicit_ip_subnet() {
        let context = setup_external_subnet_test(
            "can_insert_external_subnet_from_explicit_ip_subnet",
        )
        .await;
        let ip_subnet = "2001:db8:1::/48".parse().unwrap();
        let mut subnets = Vec::with_capacity(3);
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: ip_subnet,
                    },
                },
            )
            .await
            .expect("able to insert subnet explicitly from IP subnet");
        assert_eq!(subnet.subnet_pool_id, context.db_pool.id().into());
        assert_eq!(subnet.subnet_pool_member_id, context.members[0].id);
        assert_eq!(subnet.subnet, ip_subnet.into());
        subnets.push(subnet);

        // We can take another couple of chunks of the next subnet pool member
        // too.
        for (i, ip_subnet) in [
            "2001:db8:2:0::/64".parse().unwrap(),
            "2001:db8:2:1::/64".parse().unwrap(),
        ]
        .into_iter()
        .enumerate()
        {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("sub{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Explicit {
                            subnet: ip_subnet,
                        },
                    },
                )
                .await
                .expect("able to insert subnet explicitly from IP subnet");
            assert_eq!(subnet.subnet_pool_id, context.db_pool.id().into());
            assert_eq!(subnet.subnet_pool_member_id, context.members[1].id);
            assert_eq!(subnet.subnet, ip_subnet.into());
            subnets.push(subnet);
        }

        // We can delete them all now.
        for subnet in subnets.into_iter() {
            let authz_subnet = authz::ExternalSubnet::new(
                context.authz_project.clone(),
                subnet.id(),
                LookupType::ById(subnet.id().into_untyped_uuid()),
            );
            context
                .db
                .datastore()
                .delete_external_subnet(context.db.opctx(), &authz_subnet)
                .await
                .expect("able to delete external subnet");
        }

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_request_explicit_ip_subnet_outside_of_linked_pools() {
        let context = setup_external_subnet_test(
            "cannot_request_explicit_ip_subnet_outside_of_linked_pools",
        )
        .await;
        let ip_subnet = "2001:db8:a::/48".parse().unwrap();
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: ip_subnet,
                    },
                },
            )
            .await
            .expect_err(
                "unable to insert subnet explicitly from IP subnet \
                outside of the linked pools",
            );
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "The requested IP subnet is not contained in any \
            subnet pool available in the current silo."
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_delete_external_subnet_attached_to_instance() {
        let context = setup_external_subnet_test(
            "cannot_delete_external_subnet_attached_to_instance",
        )
        .await;
        let ip_subnet = "2001:db8:1::/64".parse().unwrap();
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: ip_subnet,
                    },
                },
            )
            .await
            .expect("able to insert subnet explicitly from IP subnet");
        assert_eq!(subnet.subnet_pool_id, context.db_pool.id().into());
        assert_eq!(subnet.subnet_pool_member_id, context.members[0].id);
        assert_eq!(subnet.subnet, ip_subnet.into());

        // "attach" it.
        let instance_id = uuid::Uuid::new_v4();
        {
            use nexus_db_schema::schema::external_subnet::dsl;
            diesel::update(
                dsl::external_subnet
                    .filter(dsl::id.eq(to_db_typed_uuid(subnet.id()))),
            )
            .set((
                dsl::attach_state.eq(IpAttachState::Attached),
                dsl::instance_id.eq(Some(instance_id)),
            ))
            .execute_async(
                &*context
                    .db
                    .datastore()
                    .pool_connection_authorized(context.db.opctx())
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
        }

        // We should fail to delete it now.
        let authz_subnet = authz::ExternalSubnet::new(
            context.authz_project.clone(),
            subnet.id(),
            LookupType::ById(subnet.id().into_untyped_uuid()),
        );
        let err = context
            .db
            .datastore()
            .delete_external_subnet(context.db.opctx(), &authz_subnet)
            .await
            .expect_err("unable to delete external subnet");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "Cannot delete external subnet while it is attached \
            to an instance. Detach it and try again."
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn can_insert_external_subnet_from_explicit_pool_selection() {
        let context = setup_external_subnet_test(
            "can_insert_external_subnet_from_explicit_pool_selection",
        )
        .await;
        let prefix_length = 64;
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Explicit {
                            pool: NameOrId::Id(
                                context.db_pool.id().into_untyped_uuid(),
                            ),
                        },
                        prefix_length,
                    },
                },
            )
            .await
            .expect("able to insert subnet explicitly from subnet pool");
        assert_eq!(subnet.subnet_pool_id, context.db_pool.id().into());
        assert_eq!(subnet.subnet_pool_member_id, context.members[0].id);

        // Should take the first /64 from any pool member.
        let expected_subnet = IpNet::new(
            oxnet::IpNet::from(context.members[0].subnet).addr(),
            prefix_length,
        )
        .unwrap();
        assert_eq!(oxnet::IpNet::from(subnet.subnet), expected_subnet);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn can_insert_external_subnet_from_ip_version() {
        let context = setup_external_subnet_test(
            "can_insert_external_subnet_from_ip_version",
        )
        .await;
        let prefix_length = 64;
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto {
                            ip_version: Some(IpVersion::V6),
                        },
                        prefix_length,
                    },
                },
            )
            .await
            .expect("able to insert subnet from IP version");
        assert_eq!(subnet.subnet_pool_id, context.db_pool.id().into());
        assert_eq!(subnet.subnet_pool_member_id, context.members[0].id);

        // Should take the first /64 from any pool member.
        let expected_subnet = IpNet::new(
            oxnet::IpNet::from(context.members[0].subnet).addr(),
            prefix_length,
        )
        .unwrap();
        assert_eq!(oxnet::IpNet::from(subnet.subnet), expected_subnet);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn can_insert_external_subnet_using_default_pool() {
        let context = setup_external_subnet_test(
            "can_insert_external_subnet_using_default_pool",
        )
        .await;
        let prefix_length = 64;
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length,
                    },
                },
            )
            .await
            .expect("able to insert subnet using default pool");
        assert_eq!(subnet.subnet_pool_id, context.db_pool.id().into());
        assert_eq!(subnet.subnet_pool_member_id, context.members[0].id);

        // Should take the first /64 from any pool member.
        let expected_subnet = IpNet::new(
            oxnet::IpNet::from(context.members[0].subnet).addr(),
            prefix_length,
        )
        .unwrap();
        assert_eq!(oxnet::IpNet::from(subnet.subnet), expected_subnet);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_insert_overlapping_external_subnets() {
        let context = setup_external_subnet_test(
            "cannot_insert_overlapping_external_subnets",
        )
        .await;
        let ip_subnet = "2001:db8:1::/64".parse().unwrap();
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: ip_subnet,
                    },
                },
            )
            .await
            .expect("able to insert subnet explicitly from IP subnet");
        assert_eq!(subnet.subnet_pool_id, context.db_pool.id().into());
        assert_eq!(subnet.subnet_pool_member_id, context.members[0].id);
        assert_eq!(subnet.subnet, ip_subnet.into());

        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-other-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: ip_subnet,
                    },
                },
            )
            .await
            .expect_err("not able to insert overlapping subnet");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            SUBNET_OVERLAPS_EXISTING_ERR_MSG,
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fail_to_allocate_external_subnet_with_bad_prefix() {
        let context = setup_external_subnet_test(
            "fail_to_allocate_external_subnet_with_bad_prefix",
        )
        .await;
        let ip_subnet = "2001:db8::/32".parse().unwrap();
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: ip_subnet,
                    },
                },
            )
            .await
            .expect_err("fail to insert subnet with bad prefix");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            NO_LINKED_POOL_CONTAINS_SUBNET_ERR_MSG,
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn fail_on_subnet_pool_exhaustion() {
        let context =
            setup_external_subnet_test("fail_on_subnet_pool_exhaustion").await;
        // Take the whole member range for each subnet.
        let mut subnets = Vec::with_capacity(context.members.len());
        for (i, member) in context.members.iter().enumerate() {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("sub{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Auto {
                            pool_selector: PoolSelector::Auto {
                                ip_version: None,
                            },
                            prefix_length: 48,
                        },
                    },
                )
                .await
                .expect("able to insert subnet from default pool");
            assert_eq!(subnet.subnet, member.subnet);
            subnets.push(subnet);
        }

        // Trying to take another should fail.
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "subn".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length: 48,
                    },
                },
            )
            .await
            .expect_err("unable to insert subnet when all members are used");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "Could not allocate a /48 subnet from the default \
            subnet pool for the current silo",
        );

        // Also fail, but since we're requesting a pool by version, the error
        // message should reflect that.
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "subn".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto {
                            ip_version: Some(IpVersion::V6),
                        },
                        prefix_length: 48,
                    },
                },
            )
            .await
            .expect_err("unable to insert subnet when all members are used");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "Could not allocate a /48 subnet from the default \
            IPv6 subnet pool for the current silo",
        );

        // Also fail, but since we're requesting a pool, the error message
        // should reflect that.
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "subn".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Explicit {
                            pool: NameOrId::Id(
                                context.authz_pool.id().into_untyped_uuid(),
                            ),
                        },
                        prefix_length: 48,
                    },
                },
            )
            .await
            .expect_err("unable to insert subnet when all members are used");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            format!(
                "Could not allocate a /48 subnet \
                from the subnet pool with ID '{}'",
                context.authz_pool.id().into_untyped_uuid(),
            ),
        );

        // Also fail, but since we're requesting a pool _by name_, the error
        // message should reflect that.
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "subn".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Explicit {
                            pool: NameOrId::Name(
                                context.db_pool.name().clone(),
                            ),
                        },
                        prefix_length: 56,
                    },
                },
            )
            .await
            .expect_err("unable to insert subnet when all members are used");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            format!(
                "Could not allocate a /56 subnet \
                from the subnet pool with name '{}'",
                context.db_pool.name(),
            ),
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn creating_subnet_with_multiple_default_pools_fails() {
        let context = setup_external_subnet_test(
            "creating_subnet_with_multiple_default_pools_fails",
        )
        .await;

        // Add an IPv4 Subnet Pool and link it. We now have more than one
        // default.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "other-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = context
            .db
            .datastore()
            .create_subnet_pool(context.db.opctx(), params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.id(),
            LookupType::ById(db_pool.id().into_untyped_uuid()),
        );
        context
            .db
            .datastore()
            .link_subnet_pool_to_silo(
                context.db.opctx(),
                &authz_pool,
                &context.authz_silo,
                true,
            )
            .await
            .expect("able to link pool to default silo");

        // Now when we try to allocate by taking "the" default for our silo, we
        // should fail predictably.
        let prefix_length = 64;
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length,
                    },
                },
            )
            .await
            .expect_err("should fail with multiple default pools");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            MULTIPLE_LINKED_DEFAULT_POOLS_ERR_MSG,
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn creating_subnet_with_no_default_pools_fails() {
        let context = setup_external_subnet_test(
            "creating_subnet_with_no_default_pools_fails",
        )
        .await;

        // Unlink the existing default pool.
        context
            .db
            .datastore()
            .unlink_subnet_pool_from_silo(
                context.db.opctx(),
                &context.authz_pool,
                &context.db_pool,
                &context.authz_silo,
            )
            .await
            .expect("able to unlink pool");

        // Now when we try to allocate by taking "the" default for our silo, we
        // should fail predictably.
        let prefix_length = 64;
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length,
                    },
                },
            )
            .await
            .expect_err("should fail with multiple default pools");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(message.external_message(), NO_LINKED_DEFAULT_POOL_ERR_MSG,);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn creating_subnet_ignores_deleted_default_pool() {
        use nexus_db_schema::schema::subnet_pool::dsl as pool_dsl;

        let context = setup_external_subnet_test(
            "creating_subnet_ignores_deleted_default_pool",
        )
        .await;

        let c = diesel::update(
            pool_dsl::subnet_pool
                .find(context.db_pool.id().into_untyped_uuid()),
        )
        .set(pool_dsl::time_deleted.eq(Utc::now()))
        .execute_async(
            &*context
                .db
                .datastore()
                .pool_connection_authorized(context.db.opctx())
                .await
                .unwrap(),
        )
        .await
        .expect("should be able to soft-delete subnet pool");
        assert_eq!(c, 1, "should have deleted something");

        let prefix_length = 64;
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto {
                            ip_version: Some(IpVersion::V6),
                        },
                        prefix_length,
                    },
                },
            )
            .await
            .expect_err("deleted default pool should be ignored");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(message.external_message(), NO_LINKED_DEFAULT_POOL_ERR_MSG);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn external_subnet_allocation_takes_smallest_gap_at_member_start() {
        let context = setup_external_subnet_test(
            "external_subnet_allocation_takes_smallest_gap_at_member_start",
        )
        .await;

        // Allocate 2 /56s.
        let mut subnets = Vec::with_capacity(2);
        let prefix_length = 56;
        for i in 0..subnets.capacity() {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("sub{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Auto {
                            pool_selector: PoolSelector::Auto {
                                ip_version: None,
                            },
                            prefix_length,
                        },
                    },
                )
                .await
                .expect("able to insert subnet using default pool");
            subnets.push(subnet);
        }

        // Free the first one.
        context
            .db
            .datastore()
            .delete_external_subnet(
                context.db.opctx(),
                &authz::ExternalSubnet::new(
                    context.authz_project.clone(),
                    subnets[0].id(),
                    LookupType::ById(subnets[0].id().into_untyped_uuid()),
                ),
            )
            .await
            .expect("able to delete external subnet we just made");

        // And allocate it again.
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "sub".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length,
                    },
                },
            )
            .await
            .expect("able to insert subnet using default pool");
        assert_eq!(subnet.subnet, subnets[0].subnet);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn external_subnet_allocation_of_consecutive_single_addresses() {
        let context = setup_external_subnet_test(
            "external_subnet_allocation_of_consecutive_single_addresses",
        )
        .await;

        // Add a member that permits allocating single addresses (/128s).
        let member_subnet: IpNet = "2001:db8:4::/48".parse().unwrap();
        context
            .db
            .datastore()
            .add_subnet_pool_member(
                context.db.opctx(),
                &context.authz_pool,
                &context.db_pool,
                &SubnetPoolMemberAdd {
                    subnet: member_subnet,
                    min_prefix_length: Some(48),
                    max_prefix_length: Some(128),
                },
            )
            .await
            .expect("able to add /128-capable pool member");

        // Allocate two consecutive /128s. Only the new member can fit a /128,
        // so both come from it, at its first two addresses.
        let prefix_length = 128;
        let mut subnets = Vec::with_capacity(2);
        for i in 0..subnets.capacity() {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("single{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Auto {
                            pool_selector: PoolSelector::Auto {
                                ip_version: None,
                            },
                            prefix_length,
                        },
                    },
                )
                .await
                .expect("able to allocate consecutive single-address subnets");
            subnets.push(subnet);
        }

        // The two allocations must be distinct, and the second must be the
        // address immediately following the first.
        assert_ne!(subnets[0].subnet, subnets[1].subnet);
        let first: IpNet = "2001:db8:4::/128".parse().unwrap();
        let second: IpNet = "2001:db8:4::1/128".parse().unwrap();
        assert_eq!(oxnet::IpNet::from(subnets[0].subnet), first);
        assert_eq!(oxnet::IpNet::from(subnets[1].subnet), second);

        // Explicitly request one of the /128s we just allocated to confirm
        // we get the overlap error.
        let err = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "explicit-dup".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: first,
                    },
                },
            )
            .await
            .expect_err("cannot explicitly request an allocated subnet");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            SUBNET_OVERLAPS_EXISTING_ERR_MSG,
        );

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn external_subnet_allocation_takes_smallest_gap_in_member_middle() {
        let context = setup_external_subnet_test(
            "external_subnet_allocation_takes_smallest_gap_in_member_middle",
        )
        .await;

        // Allocate 3 /56s.
        let mut subnets = Vec::with_capacity(3);
        let prefix_length = 56;
        for i in 0..subnets.capacity() {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("sub{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Auto {
                            pool_selector: PoolSelector::Auto {
                                ip_version: None,
                            },
                            prefix_length,
                        },
                    },
                )
                .await
                .expect("able to insert subnet using default pool");
            subnets.push(subnet);
        }

        // Free the middle one.
        context
            .db
            .datastore()
            .delete_external_subnet(
                context.db.opctx(),
                &authz::ExternalSubnet::new(
                    context.authz_project.clone(),
                    subnets[1].id(),
                    LookupType::ById(subnets[1].id().into_untyped_uuid()),
                ),
            )
            .await
            .expect("able to delete external subnet we just made");

        // And allocate it again.
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "sub".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length,
                    },
                },
            )
            .await
            .expect("able to insert subnet using default pool");
        assert_eq!(subnet.subnet, subnets[1].subnet);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn external_subnet_allocation_skips_too_small_gaps_in_member_middle()
    {
        let context = setup_external_subnet_test(
            "external_subnet_allocation_skips_too_small_gaps_in_member_middle",
        )
        .await;

        // Allocate 3 /56s.
        let mut minis = Vec::with_capacity(3);
        let prefix_length = 56;
        for i in 0..3 {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("sub{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Auto {
                            pool_selector: PoolSelector::Auto {
                                ip_version: None,
                            },
                            prefix_length,
                        },
                    },
                )
                .await
                .expect("able to insert subnet using default pool");
            println!("{}", subnet.subnet);
            minis.push(subnet);
        }

        // Free the middle one.
        context
            .db
            .datastore()
            .delete_external_subnet(
                context.db.opctx(),
                &authz::ExternalSubnet::new(
                    context.authz_project.clone(),
                    minis[1].id(),
                    LookupType::ById(minis[1].id().into_untyped_uuid()),
                ),
            )
            .await
            .expect("able to delete external subnet we just made");

        // Now if we try to take a /48, which won't fit in the gap we just made,
        // it should come from the next pool member. That's the next place we
        // have a prefix-aligned /48.
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "sub".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length: 48,
                    },
                },
            )
            .await
            .expect("able to insert subnet using default pool");
        assert_eq!(subnet.subnet, context.members[1].subnet);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn external_subnet_allocation_skips_too_small_gaps_at_member_start() {
        let context = setup_external_subnet_test(
            "external_subnet_allocation_skips_too_small_gaps_at_member_start",
        )
        .await;

        // Allocate 2 /56s.
        let mut minis = Vec::with_capacity(2);
        let prefix_length = 56;
        for i in 0..minis.capacity() {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("sub{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Auto {
                            pool_selector: PoolSelector::Auto {
                                ip_version: None,
                            },
                            prefix_length,
                        },
                    },
                )
                .await
                .expect("able to insert subnet using default pool");
            println!("{}", subnet.subnet);
            minis.push(subnet);
        }

        // Free the first one.
        context
            .db
            .datastore()
            .delete_external_subnet(
                context.db.opctx(),
                &authz::ExternalSubnet::new(
                    context.authz_project.clone(),
                    minis[0].id(),
                    LookupType::ById(minis[0].id().into_untyped_uuid()),
                ),
            )
            .await
            .expect("able to delete external subnet we just made");

        // Now if we try to take a /48, which won't fit in the gap we just made,
        // it should come from the next pool member. That's the next place we
        // have a prefix-aligned /48.
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "sub".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length: 48,
                    },
                },
            )
            .await
            .expect("able to insert subnet using default pool");
        assert_eq!(subnet.subnet, context.members[1].subnet);

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn external_subnet_allocation_skips_too_small_prefix_aligned_gap() {
        let context = setup_external_subnet_test(
            "external_subnet_allocation_skips_too_small_prefix_aligned_gap",
        )
        .await;

        // Allocate 4 /57s.
        let mut minis = Vec::with_capacity(4);
        let prefix_length = 57;
        for i in 0..minis.capacity() {
            let subnet = context
                .db
                .datastore()
                .create_external_subnet(
                    context.db.opctx(),
                    &DEFAULT_SILO_ID,
                    &context.authz_project,
                    ExternalSubnetCreate {
                        identity: IdentityMetadataCreateParams {
                            name: format!("sub{i}").parse().unwrap(),
                            description: String::new(),
                        },
                        allocator: ExternalSubnetAllocator::Auto {
                            pool_selector: PoolSelector::Auto {
                                ip_version: None,
                            },
                            prefix_length,
                        },
                    },
                )
                .await
                .expect("able to insert subnet using default pool");
            println!("{}", subnet.subnet);
            minis.push(subnet);
        }

        // Free the third one.
        context
            .db
            .datastore()
            .delete_external_subnet(
                context.db.opctx(),
                &authz::ExternalSubnet::new(
                    context.authz_project.clone(),
                    minis[0].id(),
                    LookupType::ById(minis[0].id().into_untyped_uuid()),
                ),
            )
            .await
            .expect("able to delete external subnet we just made");

        // Now, if we try to take a /56, we should take the one after the last
        // mini. The issue here is that the gap we just freed is aligned to a
        // /56 boundary, but it's not big enough or our /56, since it's just a
        // /57.
        let subnet = context
            .db
            .datastore()
            .create_external_subnet(
                context.db.opctx(),
                &DEFAULT_SILO_ID,
                &context.authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "sub".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        pool_selector: PoolSelector::Auto { ip_version: None },
                        prefix_length: 56,
                    },
                },
            )
            .await
            .expect("able to insert subnet using default pool");

        let IpNet::V6(last_mini) = IpNet::from(minis.last().unwrap().subnet)
        else {
            unreachable!("We're using IPv6 here");
        };
        let next_start = Ipv6Addr::from(u128::from(last_mini.last_addr()) + 1);
        let expected_subnet = Ipv6Net::new(next_start, 56).unwrap();
        assert_eq!(subnet.subnet, expected_subnet.into());

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[derive(Debug, EnumCount, FromRepr)]
    enum AllocationKind {
        ExplicitInvalidSubnet,
        ExplicitValidSubnet,
        ExplicitPool,
        AutoVersion,
        AutoDefaultPool,
    }

    impl Distribution<AllocationKind> for StandardUniform {
        fn sample<R: Rng + ?Sized>(&self, rng: &mut R) -> AllocationKind {
            AllocationKind::from_repr(
                rng.random_range(0..AllocationKind::COUNT),
            )
            .unwrap()
        }
    }

    fn random_network_in(
        rng: &mut ThreadRng,
        net: Ipv6Net,
        prefix: u8,
    ) -> Ipv6Net {
        assert!(prefix >= net.width());
        assert!(prefix <= 128);
        let base = u128::from(net.first_addr());
        let rand_bits = prefix - net.width();
        let rand_addr = rng.random::<u128>() & ((1u128 << rand_bits) - 1);
        let rand_part = rand_addr << (128 - prefix);
        let addr = Ipv6Addr::from(base | rand_part);
        Ipv6Net::new(addr, prefix).unwrap()
    }

    fn random_member_subnet(
        member: &SubnetPoolMember,
        rng: &mut ThreadRng,
    ) -> IpNet {
        let min: u8 = member.min_prefix_length().into();
        let max: u8 = member.max_prefix_length().into();
        let prefix = rng.random_range(min..=max);

        // Create a completely random address, mask it to the chosen prefix
        // length, and set the first bits to that of the member.
        let nexus_db_model::IpNet::V6(net) = member.subnet else {
            unreachable!("This test only uses IPv6 addresses");
        };
        let net: Ipv6Net = net.into();
        let subnet = random_network_in(rng, net, prefix);
        assert!(subnet.is_network_address());
        subnet.into()
    }

    fn random_network(rng: &mut ThreadRng, prefix: u8) -> IpNet {
        assert!(prefix <= 128);
        let base: u128 = rng.random();
        let netmask = if prefix == 0 { 0 } else { (!0u128) << (128 - prefix) };
        Ipv6Net::new(Ipv6Addr::from(base & netmask), prefix).unwrap().into()
    }

    fn random_allocator(
        context: &Context,
    ) -> Option<(AllocationKind, ExternalName, ExternalSubnetAllocator)> {
        let mut rng = rng();
        let prefix_length: u8 = rng.random_range(0..=64);
        let kind: AllocationKind = rng.random();
        let allocator = match kind {
            AllocationKind::ExplicitInvalidSubnet => {
                // Pick a completely random subnet. We're pretty likely to
                // be outside all the members, but retry until that's true. Make
                // sure we don't loop forever though.
                let mut i = 0;
                let subnet = loop {
                    let net = random_network(&mut rng, prefix_length);
                    if context.members.iter().all(|member| {
                        let subnet = IpNet::from(member.subnet);
                        !subnet.overlaps(&net)
                    }) {
                        break net;
                    }
                    i += 1;
                    if i > 100 {
                        println!("failed to find non-overlapping subnet");
                        return None;
                    }
                };
                ExternalSubnetAllocator::Explicit { subnet }
            }
            AllocationKind::ExplicitValidSubnet => {
                // Pick each member uniformly, generate a random subnet
                // within it.
                let member = context.members.iter().choose(&mut rng).unwrap();
                let subnet = random_member_subnet(member, &mut rng);
                ExternalSubnetAllocator::Explicit { subnet }
            }
            AllocationKind::ExplicitPool => ExternalSubnetAllocator::Auto {
                pool_selector: PoolSelector::Explicit {
                    pool: NameOrId::Id(
                        context.db_pool.id().into_untyped_uuid(),
                    ),
                },
                prefix_length,
            },
            AllocationKind::AutoVersion => ExternalSubnetAllocator::Auto {
                pool_selector: PoolSelector::Auto {
                    ip_version: Some(IpVersion::V6),
                },
                prefix_length,
            },
            AllocationKind::AutoDefaultPool => ExternalSubnetAllocator::Auto {
                pool_selector: PoolSelector::Auto { ip_version: None },
                prefix_length,
            },
        };
        Some((kind, random_name(&mut rng), allocator))
    }

    fn random_name(rng: &mut ThreadRng) -> ExternalName {
        let dist = Uniform::new('a', 'z').unwrap();
        rng.sample_iter(dist).take(16).collect::<String>().parse().unwrap()
    }

    async fn free_random_subnet(
        context: &Context,
        allocated_subnets: &mut BTreeMap<Ipv6Net, ExternalSubnetUuid>,
    ) {
        // Free a random subnet.
        let Some((addrs, key)) = allocated_subnets
            .iter()
            .choose(&mut rand::rng())
            .map(|(a, k)| (*a, *k))
        else {
            return;
        };
        println!("action=free addrs={addrs} key={key}");
        context
            .db
            .datastore()
            .delete_external_subnet(
                context.db.opctx(),
                &authz::ExternalSubnet::new(
                    context.authz_project.clone(),
                    key,
                    LookupType::by_id(key),
                ),
            )
            .await
            .expect("able to delete existing external subnet");
        let _ = allocated_subnets.remove(&addrs).unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn stress_test_external_subnet_allocation() {
        let context = setup_external_subnet_test(
            "stress_test_external_subnet_allocation",
        )
        .await;
        const FREE_PROB: f64 = 0.25;
        const N_ACTIONS: usize = 1_000;
        let mut allocated_subnets =
            BTreeMap::<Ipv6Net, ExternalSubnetUuid>::new();
        for _ in 0..N_ACTIONS {
            if rand::random_bool(FREE_PROB) {
                free_random_subnet(&context, &mut allocated_subnets).await;
            } else {
                // Perform a random allocation
                let Some((kind, subnet_name, allocator)) =
                    random_allocator(&context)
                else {
                    free_random_subnet(&context, &mut allocated_subnets).await;
                    continue;
                };
                let result = context
                    .db
                    .datastore()
                    .create_external_subnet(
                        context.db.opctx(),
                        &DEFAULT_SILO_ID,
                        &context.authz_project,
                        ExternalSubnetCreate {
                            identity: IdentityMetadataCreateParams {
                                name: subnet_name,
                                description: String::new(),
                            },
                            allocator: allocator.clone(),
                        },
                    )
                    .await;
                println!(
                    "action={kind:?} selector={allocator:?} result={result:?}"
                );
                match kind {
                    AllocationKind::ExplicitInvalidSubnet => {
                        let Err(Error::InvalidRequest { message }) = &result
                        else {
                            panic!(
                                "Expected an error trying to insert an invalid \
                                subnet explicitly, selector={allocator:#?}, \
                                result={result:#?}",
                            );
                        };
                        assert_eq!(
                            message.external_message(),
                            NO_LINKED_POOL_CONTAINS_SUBNET_ERR_MSG
                        );
                    }
                    AllocationKind::ExplicitValidSubnet => {
                        // If the subnet we asked for overlaps with any of the ones
                        // we've already inserted, this should fail. Otherwise it
                        // should either succeed or fail. Exhaustion is not a
                        // separate error message here, because we're not
                        // automatically allocated a subnet.
                        let ExternalSubnetAllocator::Explicit {
                            subnet: requested_subnet,
                        } = &allocator
                        else {
                            unreachable!();
                        };
                        let IpNet::V6(requested_v6_net) = requested_subnet
                        else {
                            unreachable!();
                        };
                        let overlapping =
                            allocated_subnets.iter().find(|(subnet, _key)| {
                                subnet.overlaps(requested_v6_net)
                            });
                        if let Some((subnet, _key)) = overlapping {
                            let Err(Error::InvalidRequest { message }) =
                                &result
                            else {
                                panic!(
                                    "Expected InvalidRequest when inserting an \
                                    explicit subnet that overlaps with one we've
                                    already allocated, selector={allocator:#?}, \
                                    allocated_subnet={subnet}, result={result:#?}"
                                );
                            };
                            assert_eq!(
                                message.external_message(),
                                SUBNET_OVERLAPS_EXISTING_ERR_MSG,
                            );
                        } else {
                            let Ok(external_subnet) = &result else {
                                panic!(
                                    "Expected to succeed inserting an explicit \
                                    subnet that doesn't overlap with any we've \
                                    already inserted, selector={allocator:#?}, \
                                    result={result:#?}",
                                );
                            };
                            let IpNet::V6(subnet) =
                                IpNet::from(external_subnet.subnet)
                            else {
                                unreachable!();
                            };
                            allocated_subnets
                                .insert(subnet, external_subnet.id());
                        }
                    }
                    AllocationKind::ExplicitPool
                    | AllocationKind::AutoVersion
                    | AllocationKind::AutoDefaultPool => {
                        // We either succeeded, or get an exhaustion error. We
                        // should definitely not get errors about overlap, since
                        // we're picking the subnet.
                        match result {
                            Ok(subnet) => {
                                let IpNet::V6(net) = subnet.subnet.into()
                                else {
                                    unreachable!();
                                };
                                if let Some((overlapping, _)) =
                                    allocated_subnets.iter().find(
                                        |(subnet, _key)| subnet.overlaps(&net),
                                    )
                                {
                                    panic!(
                                        "Automatically created subnet overlaps an \
                                        existing, existing={}, new={}",
                                        overlapping, net,
                                    );
                                }
                                // Insert the new one.
                                allocated_subnets.insert(net, subnet.id());
                            }
                            Err(Error::InvalidRequest { message }) => {
                                let ExternalSubnetAllocator::Auto {
                                    prefix_length,
                                    ..
                                } = &allocator
                                else {
                                    unreachable!();
                                };
                                let expected_message = match kind {
                                    AllocationKind::ExplicitInvalidSubnet
                                    | AllocationKind::ExplicitValidSubnet => {
                                        unreachable!()
                                    }
                                    AllocationKind::ExplicitPool => {
                                        format!(
                                            "Could not allocate a /{prefix_length} subnet \
                                            from the subnet pool with ID '{}'",
                                            context.authz_pool.id(),
                                        )
                                    }
                                    AllocationKind::AutoVersion => {
                                        format!(
                                            "Could not allocate a /{prefix_length} subnet \
                                            from the default IPv6 subnet pool \
                                            for the current silo",
                                        )
                                    }
                                    AllocationKind::AutoDefaultPool => {
                                        format!(
                                            "Could not allocate a /{prefix_length} subnet \
                                            from the default subnet pool \
                                            for the current silo",
                                        )
                                    }
                                };
                                assert_eq!(
                                    message.external_message(),
                                    expected_message,
                                    "Expected an error message about \
                                    pool exhaustion"
                                );
                            }
                            Err(other) => {
                                panic!(
                                    "Expected to succeed or fail with an \
                                    InvalidRequest and an error message \
                                    about pool exhaustion,found: {other:#?}"
                                );
                            }
                        }
                    }
                }
            }
        }
        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn handle_overflow_at_subnet_boundaries() {
        let logctx =
            dev::test_setup_log("handle_overflow_at_subnet_boundaries");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, link it to the default silo
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );
        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("able to link pool to default silo");

        // Create one member in the pool, explicitly chosen to be at the end of
        // the IP address space.
        let _member = datastore
            .add_subnet_pool_member(
                opctx,
                &authz_pool,
                &db_pool,
                &SubnetPoolMemberAdd {
                    subnet: "255.255.255.0/24".parse().unwrap(),
                    min_prefix_length: Some(24),
                    max_prefix_length: Some(30),
                },
            )
            .await
            .expect("able to create subnet pool member");

        // Create a dummy project. This doesn't have all the details we normally
        // need, like default VPC or VPC Subnets, but it has enough to test the
        // below methods.
        let (authz_project, _db_project) = db
            .datastore()
            .project_create(
                db.opctx(),
                Project::new(
                    DEFAULT_SILO_ID,
                    ProjectCreate {
                        identity: IdentityMetadataCreateParams {
                            name: "my-project".parse().unwrap(),
                            description: String::new(),
                        },
                        defaults: None,
                    },
                ),
            )
            .await
            .expect("able to create a project");

        // Now, the real test.
        //
        // Create one external subnet that takes the upper half of the member.
        // This allocates up to 255.255.255.255 for the last address in the
        // subnet.
        let _subnet = datastore
            .create_external_subnet(
                opctx,
                &DEFAULT_SILO_ID,
                &authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "first".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: "255.255.255.128/26".parse().unwrap(),
                    },
                },
            )
            .await
            .expect("able to allocate first external subnet");

        // Now what happens when we do any other allocation?
        let subnet = datastore
            .create_external_subnet(
                opctx,
                &DEFAULT_SILO_ID,
                &authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "next".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Auto {
                        prefix_length: 26,
                        pool_selector: PoolSelector::Auto { ip_version: None },
                    },
                },
            )
            .await
            .expect("able to allocate external subnet");
        assert_eq!(
            oxnet::IpNet::from(subnet.subnet),
            "255.255.255.0/26".parse::<oxnet::IpNet>().unwrap()
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_insert_subnet_pool_member_which_overlaps_ip_pool_range() {
        let logctx = dev::test_setup_log(
            "cannot_insert_subnet_pool_member_which_overlaps_ip_pool_range",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // First create an IP Pool and range.
        let identity = IdentityMetadataCreateParams {
            name: "test-pool".parse().unwrap(),
            description: "".to_string(),
        };
        let pool = datastore
            .ip_pool_create(
                &opctx,
                IpPool::new(
                    &identity,
                    IpVersion::V6.into(),
                    IpPoolAssignment::Silos,
                ),
            )
            .await
            .expect("Failed to create IP pool");
        let authz_pool = authz::IpPool::new(
            authz::FLEET,
            pool.id(),
            LookupType::ById(pool.id()),
        );
        let range = IpRange::V6(
            Ipv6Range::new(
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1),
                Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 10),
            )
            .unwrap(),
        );
        let _range = datastore
            .ip_pool_add_range(&opctx, &authz_pool, &pool, &range)
            .await
            .expect("should insert IP Pool range");

        // Next create a Subnet Pool and try to add an overlapping range.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V6,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );

        let err = datastore
            .add_subnet_pool_member(
                opctx,
                &authz_pool,
                &db_pool,
                &SubnetPoolMemberAdd {
                    subnet: "fd00::/48".parse().unwrap(),
                    min_prefix_length: None,
                    max_prefix_length: None,
                },
            )
            .await
            .expect_err("should not be able to create subnet pool member");
        let Error::InvalidRequest { message } = &err else {
            panic!("Expected InvalidRequest, found {err:#?}");
        };
        assert_eq!(
            message.external_message(),
            "The IP subnet fd00::/48 overlaps with an existing subnet pool \
            member or IP pool range",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn updating_nonexistent_pool_silo_link_fails() {
        let logctx =
            dev::test_setup_log("updating_nonexistent_pool_silo_link_fails");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, don't link it.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );

        // Try to update it.
        let err = datastore
            .update_subnet_pool_silo_link(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect_err("should fail to update link that doesn't exist");
        let Error::ObjectNotFound { type_name, lookup_type } = &err else {
            panic!("Expected ObjectNotFound, found: {err:#?}");
        };
        assert!(matches!(type_name, ResourceType::SubnetPoolSiloLink));
        let LookupType::ByCompositeId(id) = &lookup_type else {
            panic!("Expected composite id lookup, found {lookup_type:#?}");
        };
        assert!(id.contains(&authz_silo.id().to_string()));
        assert!(id.contains(&authz_pool.id().to_string()));

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // This is probably very hard to reproduce reliably in an integration test:
    // the real delete path soft-deletes the pool and then removes link rows in
    // the next statement, so the buggy behavior depends on hitting that narrow
    // inter-statement window.
    #[tokio::test]
    async fn cannot_set_deleted_subnet_pool_as_default_even_if_link_exists() {
        use nexus_db_schema::schema::subnet_pool::dsl as pool_dsl;
        use nexus_db_schema::schema::subnet_pool_silo_link::dsl as link_dsl;

        let logctx = dev::test_setup_log(
            "cannot_set_deleted_subnet_pool_as_default_even_if_link_exists",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );
        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );

        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, false)
            .await
            .expect("should be able to link pool to default silo");

        let c = diesel::update(
            pool_dsl::subnet_pool.find(db_pool.id().into_untyped_uuid()),
        )
        .set(pool_dsl::time_deleted.eq(Utc::now()))
        .execute_async(
            &*datastore.pool_connection_authorized(opctx).await.unwrap(),
        )
        .await
        .expect("should be able to soft-delete subnet pool");
        assert_eq!(c, 1, "should have deleted something");

        let links: Vec<SubnetPoolSiloLink> = link_dsl::subnet_pool_silo_link
            .filter(
                link_dsl::subnet_pool_id.eq(to_db_typed_uuid(authz_pool.id())),
            )
            .select(SubnetPoolSiloLink::as_select())
            .load_async(
                &*datastore.pool_connection_authorized(opctx).await.unwrap(),
            )
            .await
            .expect("should still have link rows for deleted subnet pool");
        assert_eq!(links.len(), 1);

        let err = datastore
            .update_subnet_pool_silo_link(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect_err(
                "should not be able to set default on a deleted pool link",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_unset_deleted_subnet_pool_default_even_if_link_exists() {
        use nexus_db_schema::schema::subnet_pool::dsl as pool_dsl;
        use nexus_db_schema::schema::subnet_pool_silo_link::dsl as link_dsl;

        let logctx = dev::test_setup_log(
            "cannot_unset_deleted_subnet_pool_default_even_if_link_exists",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );
        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );

        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("should be able to link pool to default silo");

        let c = diesel::update(
            pool_dsl::subnet_pool.find(db_pool.id().into_untyped_uuid()),
        )
        .set(pool_dsl::time_deleted.eq(Utc::now()))
        .execute_async(
            &*datastore.pool_connection_authorized(opctx).await.unwrap(),
        )
        .await
        .expect("should be able to soft-delete subnet pool");
        assert_eq!(c, 1, "should have deleted something");

        let links: Vec<SubnetPoolSiloLink> = link_dsl::subnet_pool_silo_link
            .filter(
                link_dsl::subnet_pool_id.eq(to_db_typed_uuid(authz_pool.id())),
            )
            .select(SubnetPoolSiloLink::as_select())
            .load_async(
                &*datastore.pool_connection_authorized(opctx).await.unwrap(),
            )
            .await
            .expect("should still have link rows for deleted subnet pool");
        assert_eq!(links.len(), 1);

        let err = datastore
            .update_subnet_pool_silo_link(
                opctx,
                &authz_pool,
                &authz_silo,
                false,
            )
            .await
            .expect_err(
                "should not be able to unset default on a deleted pool link",
            );
        assert_matches!(err, Error::ObjectNotFound { .. });

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn deleting_nonexistent_pool_silo_link_fails() {
        let logctx =
            dev::test_setup_log("deleting_nonexistent_pool_silo_link_fails");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, don't link it.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );

        // Try to unlink it.
        let err = datastore
            .unlink_subnet_pool_from_silo(
                opctx,
                &authz_pool,
                &db_pool,
                &authz_silo,
            )
            .await
            .expect_err("should fail to delete link that doesn't exist");
        let Error::ObjectNotFound { type_name, lookup_type } = &err else {
            panic!("Expected ObjectNotFound, found: {err:#?}");
        };
        assert!(matches!(type_name, ResourceType::SubnetPoolSiloLink));
        let LookupType::ByCompositeId(id) = &lookup_type else {
            panic!("Expected composite id lookup, found {lookup_type:#?}");
        };
        assert!(id.contains(&authz_silo.id().to_string()));
        assert!(id.contains(&authz_pool.id().to_string()));

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn linking_subnet_pool_and_silo_multiple_times_fails() {
        let logctx = dev::test_setup_log(
            "linking_subnet_pool_and_silo_multiple_times_fails",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Create a pool, link it once.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create external subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        let _link = datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("Should succeed linking the first time");

        // Linking it again should fail.
        let err = datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect_err("Should fail linking the second time");
        assert_matches!(err, Error::ObjectAlreadyExists { .. });

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_ipv4_subnet_pool_utilization() {
        let logctx = dev::test_setup_log("test_ipv4_subnet_pool_utilization");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        let (authz_project, _db_project) = datastore
            .project_create(
                opctx,
                Project::new(
                    DEFAULT_SILO_ID,
                    ProjectCreate {
                        identity: IdentityMetadataCreateParams {
                            name: "my-project".parse().unwrap(),
                            description: String::new(),
                        },
                        defaults: None,
                    },
                ),
            )
            .await
            .expect("able to create a project");

        // Create a subnet pool.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V4,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );

        // Capacity is 0 because there are no members.
        let capacity = datastore
            .subnet_pool_total_capacity(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(capacity, 0.0);

        // Link the pool to the silo so we can allocate external subnets.
        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("able to link pool to silo");

        // Add a /24 member (256 addresses).
        let member_subnet: oxnet::IpNet = "10.0.0.0/24".parse().unwrap();
        datastore
            .add_subnet_pool_member(
                opctx,
                &authz_pool,
                &db_pool,
                &SubnetPoolMemberAdd {
                    subnet: member_subnet,
                    min_prefix_length: Some(24),
                    max_prefix_length: Some(28),
                },
            )
            .await
            .expect("able to add member");

        // Capacity is now 256.
        let capacity = datastore
            .subnet_pool_total_capacity(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(capacity, 256.0);

        // No subnets allocated yet.
        let allocated = datastore
            .subnet_pool_allocated_count(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(allocated, 0.0);

        // Allocate a /28 (16 addresses).
        datastore
            .create_external_subnet(
                opctx,
                &DEFAULT_SILO_ID,
                &authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: "10.0.0.0/28".parse().unwrap(),
                    },
                },
            )
            .await
            .expect("able to create external subnet");

        // Allocated is now 16.
        let allocated = datastore
            .subnet_pool_allocated_count(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(allocated, 16.0);

        // Capacity is unchanged.
        let capacity = datastore
            .subnet_pool_total_capacity(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(capacity, 256.0);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_ipv6_subnet_pool_utilization() {
        let logctx = dev::test_setup_log("test_ipv6_subnet_pool_utilization");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let authz_silo = authz::Silo::new(
            authz::FLEET,
            DEFAULT_SILO_ID,
            LookupType::by_id(DEFAULT_SILO_ID),
        );
        let (authz_project, _db_project) = datastore
            .project_create(
                opctx,
                Project::new(
                    DEFAULT_SILO_ID,
                    ProjectCreate {
                        identity: IdentityMetadataCreateParams {
                            name: "my-project".parse().unwrap(),
                            description: String::new(),
                        },
                        defaults: None,
                    },
                ),
            )
            .await
            .expect("able to create a project");

        // Create an IPv6 subnet pool.
        let params = SubnetPoolCreate {
            identity: IdentityMetadataCreateParams {
                name: "my-pool".parse().unwrap(),
                description: String::new(),
            },
            ip_version: IpVersion::V6,
        };
        let db_pool = datastore
            .create_subnet_pool(opctx, params)
            .await
            .expect("able to create subnet pool");
        let authz_pool = authz::SubnetPool::new(
            authz::FLEET,
            db_pool.identity.id.into(),
            LookupType::ById(db_pool.identity.id.into_untyped_uuid()),
        );

        // Link the pool to the silo.
        datastore
            .link_subnet_pool_to_silo(opctx, &authz_pool, &authz_silo, true)
            .await
            .expect("able to link pool to silo");

        // Capacity starts at 0.
        let capacity = datastore
            .subnet_pool_total_capacity(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(capacity, 0.0);

        // Add a /48 member (2^80 addresses).
        let member_subnet: oxnet::IpNet = "2001:db8:1::/48".parse().unwrap();
        datastore
            .add_subnet_pool_member(
                opctx,
                &authz_pool,
                &db_pool,
                &SubnetPoolMemberAdd {
                    subnet: member_subnet,
                    min_prefix_length: Some(48),
                    max_prefix_length: Some(64),
                },
            )
            .await
            .expect("able to add member");

        let capacity = datastore
            .subnet_pool_total_capacity(opctx, &authz_pool)
            .await
            .unwrap();
        // 2^80 is exactly representable as f64 (it's a power of 2)
        assert_eq!(capacity, (1u128 << 80) as f64);

        // No subnets allocated yet.
        let allocated = datastore
            .subnet_pool_allocated_count(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(allocated, 0.0);

        // Allocate a /64 (2^64 addresses).
        datastore
            .create_external_subnet(
                opctx,
                &DEFAULT_SILO_ID,
                &authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: "my-subnet".parse().unwrap(),
                        description: String::new(),
                    },
                    allocator: ExternalSubnetAllocator::Explicit {
                        subnet: "2001:db8:1::/64".parse().unwrap(),
                    },
                },
            )
            .await
            .expect("able to create external subnet");

        let allocated = datastore
            .subnet_pool_allocated_count(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(allocated, (1u128 << 64) as f64);

        // Capacity is unchanged.
        let capacity = datastore
            .subnet_pool_total_capacity(opctx, &authz_pool)
            .await
            .unwrap();
        assert_eq!(capacity, (1u128 << 80) as f64);

        // Add a second, larger member.
        let big_subnet: oxnet::IpNet = "2001:db9::/32".parse().unwrap();
        datastore
            .add_subnet_pool_member(
                opctx,
                &authz_pool,
                &db_pool,
                &SubnetPoolMemberAdd {
                    subnet: big_subnet,
                    min_prefix_length: Some(32),
                    max_prefix_length: Some(64),
                },
            )
            .await
            .expect("able to add second member");

        let capacity = datastore
            .subnet_pool_total_capacity(opctx, &authz_pool)
            .await
            .unwrap();
        // /48 has 2^80, /32 has 2^96. Both are exact as f64; their sum
        // is also exact because they differ by only 16 powers of 2.
        assert_eq!(capacity, (1u128 << 80) as f64 + (1u128 << 96) as f64);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn cannot_delete_project_with_outstanding_external_subnet() {
        let context = setup_external_subnet_test(
            "cannot_delete_project_with_outstanding_external_subnet",
        )
        .await;
        let (opctx, datastore) = (context.db.opctx(), context.db.datastore());
        let authz_project = &context.authz_project;
        let fetch_project = async || {
            LookupPath::new(opctx, datastore)
                .project_id(authz_project.id())
                .fetch()
                .await
                .expect("should be able to fetch test project")
                .2
        };
        let db_project = fetch_project().await;

        let subnet_name = "subnet";
        let subnet = datastore
            .create_external_subnet(
                opctx,
                &DEFAULT_SILO_ID,
                &authz_project,
                ExternalSubnetCreate {
                    identity: IdentityMetadataCreateParams {
                        name: subnet_name.parse().unwrap(),
                        description: String::new(),
                    },
                    // Use the default IPv6 pool
                    allocator: ExternalSubnetAllocator::Auto {
                        prefix_length: 64,
                        pool_selector: PoolSelector::Auto {
                            ip_version: Some(IpVersion::V6),
                        },
                    },
                },
            )
            .await
            .expect("able to create subnet in project");
        let authz_subnet = authz::ExternalSubnet::new(
            authz_project.clone(),
            subnet.id(),
            LookupType::ById(subnet.id().into_untyped_uuid()),
        );

        // We shouldn't be able to delete the project, because of the above
        // subnet.
        let err = datastore
            .project_delete(opctx, authz_project, &db_project)
            .await
            .expect_err("failure deleting project with outstanding subnet");
        let Error::InvalidRequest { message } = &err else {
            panic!(
                "Expected an InvalidRequest when deleting \
                a project while it still has an outstanding \
                external subnet, but found: {err:#?}",
            );
        };
        assert_eq!(
            message.external_message(),
            &format!(
                "project to be deleted contains an external subnet: \
                {subnet_name}"
            ),
        );

        // Delete the subnet and try again, which should work.
        datastore
            .delete_external_subnet(opctx, &authz_subnet)
            .await
            .expect("able to delete external subnet from project");

        // Creating the subnet bumped the project's rcgen, so deleting with the
        // stale record we got at creation time should fail.
        let err = datastore
            .project_delete(opctx, &authz_project, &db_project)
            .await
            .expect_err(
                "should not be able to delete project with stale rcgen",
            );
        let Error::InvalidRequest { message } = &err else {
            panic!(
                "Expected an InvalidRequest when deleting a project \
                with a stale rcgen, but found: {err:#?}",
            );
        };
        assert_eq!(
            message.external_message(),
            "deletion failed due to concurrent modification",
        );

        // Refetching the project and deleting it should work.
        let db_project = fetch_project().await;
        datastore
            .project_delete(opctx, &authz_project, &db_project)
            .await
            .expect("should be able to delete project after deleting subnet");

        context.db.terminate().await;
        context.logctx.cleanup_successful();
    }
}
