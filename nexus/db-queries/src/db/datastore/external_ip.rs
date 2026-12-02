// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! [`DataStore`] methods on [`ExternalIp`]s.

use super::DataStore;
use super::SQL_BATCH_SIZE;
use crate::authz;
use crate::authz::ApiResource;
use crate::context::OpContext;
use crate::db::collection_attach::AttachError;
use crate::db::collection_attach::DatastoreAttachTarget;
use crate::db::collection_detach::DatastoreDetachTarget;
use crate::db::collection_detach::DetachError;
use crate::db::datastore::SoftDeleteResult;
use crate::db::model::ExternalIp;
use crate::db::model::FloatingIp;
use crate::db::model::IncompleteExternalIp;
use crate::db::model::IpKind;
use crate::db::model::IpPool;
use crate::db::model::IpPoolType;
use crate::db::model::Name;
use crate::db::model::to_db_typed_uuid;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use crate::db::queries::external_ip::MAX_EXTERNAL_IPS_PER_INSTANCE;
use crate::db::queries::external_ip::NextExternalIp;
use crate::db::queries::external_ip::SAFE_TO_ATTACH_INSTANCE_STATES;
use crate::db::queries::external_ip::SAFE_TO_ATTACH_INSTANCE_STATES_CREATING;
use crate::db::update_and_check::UpdateAndCheck;
use crate::db::update_and_check::UpdateStatus;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::Utc;
use diesel::prelude::*;
use diesel::result::Error as DieselError;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::TransactionError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_errors::retryable;
use nexus_db_lookup::DbConnection;
use nexus_db_lookup::LookupPath;
use nexus_db_model::FloatingIpUpdate;
use nexus_db_model::Instance;
use nexus_db_model::IpAttachState;
use nexus_db_model::IpVersion;
use nexus_db_model::NetworkInterfaceKind;
use nexus_types::deployment::OmicronZoneExternalIp;
use nexus_types::identity::Resource;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::ResourceType;
use omicron_common::api::external::UpdateResult;
use omicron_common::api::external::http_pagination::PaginatedBy;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::InstanceUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::ProjectUuid;
use ref_cast::RefCast;
use sled_agent_types::inventory::ZoneKind;
use slog::debug;
use std::net::IpAddr;
use uuid::Uuid;

/// Ephemeral IPs for an instance, with one slot per IP version.
///
/// Only used to have something nice to return from the ephemeral IPs lookup
/// function. The canonical data structure for representing these to the user is
/// the list of all external IPs on an instance.
#[derive(Debug, Clone, Default)]
pub struct InstanceEphemeralIps {
    pub v4: Option<ExternalIp>,
    pub v6: Option<ExternalIp>,
}

impl InstanceEphemeralIps {
    pub fn get(self, version: IpVersion) -> Option<ExternalIp> {
        match version {
            IpVersion::V4 => self.v4,
            IpVersion::V6 => self.v6,
        }
    }
}

/// Floating IP allocation method.
///
/// Separate from `params::AddressAllocator` because pool resolution requires
/// async authz lookup. The app layer converts API params to this type.
#[derive(Debug, Clone)]
pub enum FloatingIpAllocation {
    /// Use a specific IP address. Pool is inferred from the address since
    /// IP pool ranges cannot overlap.
    Explicit { ip: IpAddr },
    /// Auto-allocate from a pool.
    Auto {
        /// Explicit pool to allocate from. If None, uses the silo's default.
        pool: Option<authz::IpPool>,
        /// IP version for default pool selection.
        /// Required if both IPv4 and IPv6 default pools exist and no explicit
        /// pool is specified.
        ip_version: Option<IpVersion>,
    },
}

impl std::fmt::Display for FloatingIpAllocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Explicit { .. } => write!(f, "inferred"),
            Self::Auto { pool: Some(_), .. } => write!(f, "explicit"),
            Self::Auto { pool: None, .. } => write!(f, "default"),
        }
    }
}

// NOTE: This number includes the automatically-created SNAT IP for every
// instance. We need to change that allocation so that it's only when necessary,
// tracked by https://github.com/oxidecomputer/omicron/issues/9003.
//
// With the addition of dual-stack NICs, we actually get one or _two_ automatic
// SNAT addresses, one per IP stack. The code today makes it challenging to
// enforce a limit that respects this -- if you create a dual-stack NIC, you can
// create 31 external IPs, if you create a single-stack, you can have 32.
// Bumping this by 1 just moves the problem, the fundamental issue is that our
// code for attaching resources has only a single limit on the number (they're
// all homogenous) and that we still haven't fixed #9003.
const MAX_EXTERNAL_IPS_PLUS_SNAT: u32 = MAX_EXTERNAL_IPS_PER_INSTANCE + 1;

impl DataStore {
    /// Create an external IP address for source NAT for an instance.
    pub async fn allocate_instance_snat_ip(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
        instance_id: InstanceUuid,
        pool_id: Uuid,
    ) -> CreateResult<ExternalIp> {
        let silo_id = opctx.authn.silo_required()?.id();
        let data = IncompleteExternalIp::for_instance_source_nat(
            ip_id,
            instance_id.into_untyped_uuid(),
            pool_id,
            silo_id,
        );
        self.allocate_external_ip(opctx, data, LookupType::ById(pool_id)).await
    }

    /// Create an Ephemeral IP address for a probe.
    pub async fn allocate_probe_ephemeral_ip(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
        probe_id: Uuid,
        pool: Option<authz::IpPool>,
        ip_version: Option<IpVersion>,
    ) -> CreateResult<ExternalIp> {
        let (authz_pool, _pool_version) = self
            .resolve_pool_for_allocation(
                opctx,
                pool,
                IpPoolType::Unicast,
                ip_version,
            )
            .await?;
        let silo_id = opctx.authn.silo_required()?.id();
        let pool_lookup = authz_pool.lookup_type().clone();
        let data = IncompleteExternalIp::for_ephemeral_probe(
            ip_id,
            probe_id,
            authz_pool.id(),
            silo_id,
        );
        self.allocate_external_ip(opctx, data, pool_lookup).await
    }

    /// Create an Ephemeral IP address for an instance.
    ///
    /// For consistency between instance create and External IP attach/detach
    /// operations, this IP will be created in the `Attaching` state to block
    /// concurrent access.
    /// Callers must call `external_ip_complete_op` on saga completion to move
    /// the IP to `Attached`.
    ///
    /// To better handle idempotent attachment, this method returns an
    /// additional bool:
    /// - true: EIP was detached or attaching. proceed with saga.
    /// - false: EIP was attached. No-op for remainder of saga.
    pub async fn allocate_instance_ephemeral_ip(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
        instance_id: InstanceUuid,
        pool: Option<authz::IpPool>,
        ip_version: Option<IpVersion>,
        creating_instance: bool,
    ) -> CreateResult<(ExternalIp, bool)> {
        // This is slightly hacky: we need to create an unbound ephemeral IP, and
        // then attempt to bind it to respect two separate constraints:
        // - At most one Ephemeral IP per instance
        // - At most MAX external IPs per instance
        // Naturally, we now *need* to destroy the ephemeral IP if the newly alloc'd
        // IP was not attached, including on idempotent success.

        let (authz_pool, pool_version) = self
            .resolve_pool_for_allocation(
                opctx,
                pool,
                IpPoolType::Unicast,
                ip_version,
            )
            .await?;

        let silo_id = opctx.authn.silo_required()?.id();
        let pool_lookup = authz_pool.lookup_type().clone();
        let data = IncompleteExternalIp::for_ephemeral(
            ip_id,
            authz_pool.id(),
            silo_id,
        );

        // We might not be able to acquire a new IP, but in the event of an
        // idempotent or double attach this failure is allowed.
        let temp_ip = self.allocate_external_ip(opctx, data, pool_lookup).await;
        if let Err(e) = temp_ip {
            // Use the pool's version for lookup when the request didn't
            // specify one. This handles the case where an explicit pool was
            // used and the instance already has both v4 and v6 ephemeral IPs.
            let lookup_version = ip_version.unwrap_or(pool_version);
            let eph_ips =
                self.instance_lookup_ephemeral_ips(opctx, instance_id).await?;
            let eip = eph_ips.get(lookup_version).ok_or(e)?;
            return Ok((eip, false));
        }
        let temp_ip = temp_ip?;
        let allocated_version = match temp_ip.ip {
            ipnetwork::IpNetwork::V4(_) => IpVersion::V4,
            ipnetwork::IpNetwork::V6(_) => IpVersion::V6,
        };

        match self
            .begin_attach_ip(
                opctx,
                temp_ip.id,
                instance_id,
                allocated_version,
                IpKind::Ephemeral,
                creating_instance,
            )
            .await
        {
            Err(e) => {
                self.deallocate_external_ip(opctx, temp_ip.id).await?;
                Err(e)
            }
            // Idempotent case: attach failed due to a caught UniqueViolation.
            Ok(None) => {
                self.deallocate_external_ip(opctx, temp_ip.id).await?;
                let eph_ips = self
                    .instance_lookup_ephemeral_ips(opctx, instance_id)
                    .await?;
                let eip = eph_ips.get(allocated_version).ok_or_else(|| {
                    Error::internal_error(
                        "failed to lookup current ephemeral IP for idempotent attach",
                    )
                })?;
                let do_saga = eip.state != IpAttachState::Attached;
                Ok((eip, do_saga))
            }
            Ok(Some(v)) => Ok(v),
        }
    }

    /// Fetch all external IP addresses of any kind for the provided service.
    pub async fn external_ip_list_service_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        service_id: Uuid,
    ) -> Result<Vec<ExternalIp>, TransactionError<Error>> {
        use nexus_db_schema::schema::external_ip::dsl;
        dsl::external_ip
            .filter(dsl::is_service.eq(true))
            .filter(dsl::parent_id.eq(service_id))
            .filter(dsl::time_deleted.is_null())
            .select(ExternalIp::as_select())
            .get_results_async(conn)
            .await
            .map_err(|err| err.into())
    }

    /// Allocates a floating IP address for instance usage.
    pub async fn allocate_floating_ip(
        &self,
        opctx: &OpContext,
        project_id: ProjectUuid,
        identity: IdentityMetadataCreateParams,
        allocation: FloatingIpAllocation,
    ) -> CreateResult<ExternalIp> {
        let ip_id = Uuid::new_v4();

        let (authz_pool, explicit_ip) = match &allocation {
            FloatingIpAllocation::Explicit { ip } => {
                let pool = self
                    .ip_pool_fetch_containing_address_in_current_silo(
                        opctx,
                        *ip,
                        IpPoolType::Unicast,
                    )
                    .await
                    .map_err(|e| match e {
                        Error::ObjectNotFound { .. } => {
                            Error::invalid_request(format!(
                                "IP address {ip} is not in any configured pool"
                            ))
                        }
                        other => other,
                    })?;
                (pool, Some(*ip))
            }
            FloatingIpAllocation::Auto { pool, ip_version } => {
                let (pool, _pool_version) = self
                    .resolve_pool_for_allocation(
                        opctx,
                        pool.clone(),
                        IpPoolType::Unicast,
                        *ip_version,
                    )
                    .await?;
                (pool, None)
            }
        };

        debug!(
            opctx.log,
            "floating IP allocation";
            "pool_selection" => %allocation,
            "pool_id" => %authz_pool.id(),
            "project_id" => %project_id,
        );

        let silo_id = opctx.authn.silo_required()?.id();
        let data = if let Some(ip) = explicit_ip {
            IncompleteExternalIp::for_floating_explicit(
                ip_id,
                &Name(identity.name),
                &identity.description,
                project_id,
                ip,
                authz_pool.id(),
                silo_id,
            )
        } else {
            IncompleteExternalIp::for_floating(
                ip_id,
                &Name(identity.name),
                &identity.description,
                project_id,
                authz_pool.id(),
                silo_id,
            )
        };

        let pool_lookup = authz_pool.lookup_type().clone();
        self.allocate_external_ip(opctx, data, pool_lookup).await
    }

    async fn allocate_external_ip(
        &self,
        opctx: &OpContext,
        data: IncompleteExternalIp,
        pool_lookup: LookupType,
    ) -> CreateResult<ExternalIp> {
        let conn = self.pool_connection_authorized(opctx).await?;
        let ip =
            Self::allocate_external_ip_on_connection(&conn, data, pool_lookup)
                .await
                .map_err(|err| err.into_public_ignore_retries())?;
        Ok(ip)
    }

    /// Variant of [Self::allocate_external_ip] which may be called from a
    /// transaction context.
    ///
    /// `pool_lookup` describes how the pool being allocated from was looked up
    /// originally. This is used to generate a correct error message when the
    /// pool isn't found or is no longer linked, which depends on how the API
    /// request specifed the pool in the first place.
    pub(crate) async fn allocate_external_ip_on_connection(
        conn: &async_bb8_diesel::Connection<DbConnection>,
        data: IncompleteExternalIp,
        pool_lookup: LookupType,
    ) -> Result<ExternalIp, TransactionError<Error>> {
        // Name needs to be cloned out here (if present) to give users a
        // sensible error message on name collision.
        let name = data.name().clone();
        let explicit_ip = data.explicit_ip().is_some();
        NextExternalIp::new(data).get_result_async(conn).await.map_err(|e| {
            use diesel::result::DatabaseErrorKind::NotNullViolation;
            use diesel::result::DatabaseErrorKind::UniqueViolation;
            use diesel::result::Error::DatabaseError;
            use diesel::result::Error::NotFound;
            let emit_err_msg = |explicit_ip: bool,
                                msg: &str|
             -> TransactionError<Error> {
                if explicit_ip {
                    TransactionError::CustomError(Error::invalid_request(
                        "Requested external IP address not available",
                    ))
                } else {
                    TransactionError::CustomError(Error::insufficient_capacity(
                        "No external IP addresses available",
                        msg,
                    ))
                }
            };
            match e {
                DatabaseError(NotNullViolation, ref info)
                    if info.message().contains("in column \"ip\"") =>
                {
                    emit_err_msg(
                        explicit_ip,
                        "NextExternalIp::new tried to insert NULL ip",
                    )
                }
                NotFound => emit_err_msg(
                    explicit_ip,
                    "NextExternalIp::new returned NotFound",
                ),
                DatabaseError(UniqueViolation, ref info) => {
                    // Attempt to re-use same IP address.
                    if info.constraint_name() == Some("external_ip_unique") {
                        TransactionError::CustomError(Error::invalid_request(
                            "Requested external IP address not available",
                        ))
                    // Floating IP: name conflict
                    } else if info
                        .constraint_name()
                        .map(|name| name.starts_with("lookup_floating_"))
                        .unwrap_or(false)
                    {
                        TransactionError::CustomError(public_error_from_diesel(
                            e,
                            ErrorHandler::Conflict(
                                ResourceType::FloatingIp,
                                name.as_ref()
                                    .map(|m| m.as_str())
                                    .unwrap_or_default(),
                            ),
                        ))
                    } else {
                        TransactionError::CustomError(
                            crate::db::queries::external_ip::from_diesel(
                                e,
                                pool_lookup.clone(),
                            ),
                        )
                    }
                }
                _ => {
                    if retryable(&e) {
                        return TransactionError::Database(e);
                    }
                    TransactionError::CustomError(
                        crate::db::queries::external_ip::from_diesel(
                            e,
                            pool_lookup.clone(),
                        ),
                    )
                }
            }
        })
    }

    // Helper method to map an `Error` when looking up IP Pools for a specific
    // IP for an _Omicron zone_, and no such pool contains the address at all.
    pub(crate) fn map_external_ip_not_found_for_zone_error(
        err: Error,
        ip: IpAddr,
    ) -> Error {
        match err {
            Error::ObjectNotFound { .. } => Error::invalid_request(format!(
                "External IP address {ip} is not available in any \
                pool assigned to system services",
            )),
            other => other,
        }
    }

    /// Allocates an explicit IP address for an Omicron zone.
    pub async fn external_ip_allocate_omicron_zone(
        &self,
        opctx: &OpContext,
        zone_id: OmicronZoneUuid,
        zone_kind: ZoneKind,
        external_ip: OmicronZoneExternalIp,
    ) -> CreateResult<ExternalIp> {
        let (_authz_pool, db_pool) = self
            .ip_pool_fetch_containing_address_for_services(
                opctx,
                external_ip.ip(),
            )
            .await
            .map_err(|e| {
                Self::map_external_ip_not_found_for_zone_error(
                    e,
                    external_ip.ip(),
                )
            })?;
        let pool_id = db_pool.id();
        let data = IncompleteExternalIp::for_omicron_zone(
            pool_id,
            external_ip,
            zone_id,
            zone_kind,
        );
        self.allocate_external_ip(opctx, data, LookupType::ById(pool_id)).await
    }

    /// Variant of [Self::external_ip_allocate_omicron_zone] which may be called
    /// from a transaction context.
    pub(crate) async fn external_ip_allocate_omicron_zone_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        service_pool: &IpPool,
        zone_id: OmicronZoneUuid,
        zone_kind: ZoneKind,
        external_ip: OmicronZoneExternalIp,
    ) -> Result<ExternalIp, TransactionError<Error>> {
        let data = IncompleteExternalIp::for_omicron_zone(
            service_pool.id(),
            external_ip,
            zone_id,
            zone_kind,
        );
        Self::allocate_external_ip_on_connection(
            conn,
            data,
            LookupType::ById(service_pool.id()),
        )
        .await
    }

    /// List one page of all external IPs allocated to internal services
    pub async fn external_ip_list_service_all(
        &self,
        opctx: &OpContext,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<ExternalIp> {
        use nexus_db_schema::schema::external_ip::dsl;

        // We only need a system-service pool for the authz check; the IP
        // version is irrelevant (both versions have the same permissions), and
        // a v6-only rack may have no v4 pool.
        let service_pools =
            self.ip_pools_service_lookup_both_versions(opctx).await?;
        let authz_pool = &service_pools
            .any_pool()
            .ok_or_else(|| {
                Error::internal_error("no system services IP pool found")
            })?
            .authz_pool;
        opctx.authorize(authz::Action::ListChildren, authz_pool).await?;

        paginated(dsl::external_ip, dsl::id, pagparams)
            .filter(dsl::is_service)
            .filter(dsl::time_deleted.is_null())
            .select(ExternalIp::as_select())
            .get_results_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// List all external IPs allocated to internal services, making as many
    /// queries as needed to get them all
    ///
    /// This should generally not be used in API handlers or other
    /// latency-sensitive contexts, but it can make sense in saga actions or
    /// background tasks.
    pub async fn external_ip_list_service_all_batched(
        &self,
        opctx: &OpContext,
    ) -> ListResultVec<ExternalIp> {
        opctx.check_complex_operations_allowed()?;

        let mut all_ips = Vec::new();
        let mut paginator = Paginator::new(
            SQL_BATCH_SIZE,
            dropshot::PaginationOrder::Ascending,
        );
        while let Some(p) = paginator.next() {
            let batch = self
                .external_ip_list_service_all(opctx, &p.current_pagparams())
                .await?;
            paginator = p.found_batch(&batch, &|ip: &ExternalIp| ip.id);
            all_ips.extend(batch);
        }
        Ok(all_ips)
    }

    /// Attempt to move a target external IP from detached to attaching,
    /// checking that its parent instance does not have too many addresses
    /// and is in a valid state.
    ///
    /// Returns the `ExternalIp` which was modified, where possible. This
    /// is only nullable when trying to double-attach ephemeral IPs.
    /// To better handle idempotent attachment, this method returns an
    /// additional bool:
    /// - true: EIP was detached or attaching. proceed with saga.
    /// - false: EIP was attached. No-op for remainder of saga.
    async fn begin_attach_ip(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
        instance_id: InstanceUuid,
        ip_version: IpVersion,
        kind: IpKind,
        creating_instance: bool,
    ) -> Result<Option<(ExternalIp, bool)>, Error> {
        use diesel::result::DatabaseErrorKind::UniqueViolation;
        use diesel::result::Error::DatabaseError;
        use nexus_db_schema::schema::external_ip::dsl;
        use nexus_db_schema::schema::external_ip::table;
        use nexus_db_schema::schema::instance::dsl as inst_dsl;
        use nexus_db_schema::schema::instance::table as inst_table;
        use nexus_db_schema::schema::network_interface::dsl as nic_dsl;
        use nexus_db_schema::schema::network_interface::table as nic_table;

        let safe_states = if creating_instance {
            &SAFE_TO_ATTACH_INSTANCE_STATES_CREATING[..]
        } else {
            &SAFE_TO_ATTACH_INSTANCE_STATES[..]
        };

        let base_nic_query = nic_table
            .into_boxed()
            .filter(nic_dsl::parent_id.eq(instance_id.into_untyped_uuid()))
            .filter(nic_dsl::time_deleted.is_null())
            .filter(nic_dsl::is_primary.eq(true))
            .filter(nic_dsl::kind.eq(NetworkInterfaceKind::Instance));
        let has_matching_ip_stack = match ip_version {
            IpVersion::V4 => base_nic_query.select(nic_dsl::ip.is_not_null()),
            IpVersion::V6 => base_nic_query.select(nic_dsl::ipv6.is_not_null()),
        };

        let query = Instance::attach_resource_with_update_condition(
            instance_id.into_untyped_uuid(),
            ip_id,
            inst_table
                .into_boxed()
                .filter(inst_dsl::state.eq_any(safe_states))
                .filter(inst_dsl::migration_id.is_null()),
            table
                .into_boxed()
                .filter(dsl::state.eq(IpAttachState::Detached))
                .filter(dsl::kind.eq(kind))
                .filter(dsl::parent_id.is_null()),
            MAX_EXTERNAL_IPS_PLUS_SNAT,
            diesel::update(dsl::external_ip).set((
                dsl::parent_id.eq(Some(instance_id.into_untyped_uuid())),
                dsl::time_modified.eq(Utc::now()),
                dsl::state.eq(IpAttachState::Attaching),
            )),
            has_matching_ip_stack,
        );

        let mut do_saga = true;
        query.attach_and_get_result_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map(|(_, resource)| Some(resource))
        .or_else(|e: AttachError<ExternalIp, _, _>| match e {
            AttachError::CollectionNotFound => {
                Err(Error::not_found_by_id(
                    ResourceType::Instance,
                    &instance_id.into_untyped_uuid(),
                ))
            },
            AttachError::ResourceNotFound => {
                Err(if kind == IpKind::Ephemeral {
                    Error::internal_error("call-scoped ephemeral IP was lost")
                } else {
                    Error::not_found_by_id(
                        ResourceType::FloatingIp,
                        &ip_id,
                    )
                })
            },
            AttachError::NoUpdate { attached_count, update_condition_satisfied, resource, collection } => {
                match resource.state {
                    // Idempotent errors: is in progress or complete for same resource pair -- this is fine.
                    IpAttachState::Attaching if resource.parent_id == Some(instance_id.into_untyped_uuid()) =>
                        return Ok(Some(resource)),
                    IpAttachState::Attached if resource.parent_id == Some(instance_id.into_untyped_uuid()) => {
                        do_saga = false;
                        return Ok(Some(resource))
                    },
                    IpAttachState::Attached =>
                        return Err(Error::invalid_request(&format!(
                        "{kind} IP cannot be attached to one \
                         instance while still attached to another"
                    ))),
                    // User can reattempt depending on how the current saga unfolds.
                    // NB; only floating IP can return this case, eph will return
                    // a UniqueViolation.
                    IpAttachState::Attaching | IpAttachState::Detaching
                        => return Err(Error::unavail(&format!(
                        "tried to attach {kind} IP mid-attach/detach: \
                         attach will be safe to retry once operation on \
                         same IP resource completes"
                    ))),

                    IpAttachState::Detached => {},
                }

                // Attempt to attach during a migration.
                if collection.migration_id.is_some() {
                    return Err(Error::unavail(&format!(
                        "tried to attach {kind} IP while instance was migrating: \
                         detach will be safe to retry once migrate completes"
                    )))
                }

                // Attach while instance is in an unsafe state.
                let state = &collection.nexus_state;
                if !safe_states.contains(state) {
                    return Err(Error::invalid_request(&format!(
                        "cannot attach {kind} IP to instance in {state} state"
                    )));
                }

                // Too many attached external IP addresses.
                if attached_count >= i64::from(MAX_EXTERNAL_IPS_PLUS_SNAT) {
                    return Err(Error::invalid_request(&format!(
                        "an instance may not have more than \
                        {MAX_EXTERNAL_IPS_PER_INSTANCE} external IP addresses",
                    )));
                }

                // Primary NIC Missing an IP stack for this external IP.
                if !update_condition_satisfied {
                    return Err(Error::invalid_request(&format!(
                        "The {} external IP is an IP{} address, but \
                        the instance with ID {} does not have a \
                        primary network interface with a VPC-private IP{} \
                        address. Add a VPC-private IP{} address to the \
                        interface, or attach a different IP address",
                        kind,
                        ip_version,
                        instance_id,
                        ip_version,
                        ip_version,
                    )));
                }

                // Anything else, just report a generic error.
                Err(Error::internal_error(&format!("failed to attach {kind} IP")))
            },
            // This case occurs for both currently attaching and attached ephemeral IPs:
            AttachError::DatabaseError(DatabaseError(UniqueViolation, ..))
                if kind == IpKind::Ephemeral => {
                Ok(None)
            },
            AttachError::DatabaseError(e) => {
                Err(public_error_from_diesel(e, ErrorHandler::Server))
            },
        })
        .map(|eip| eip.map(|v| (v, do_saga)))
    }

    /// Attempt to move a target external IP from attached to detaching,
    /// checking that its parent instance is in a valid state.
    ///
    /// Returns the `ExternalIp` which was modified, where possible. This
    /// is only nullable when trying to double-detach ephemeral IPs.
    /// To better handle idempotent attachment, this method returns an
    /// additional bool:
    /// - true: EIP was detached or attaching. proceed with saga.
    /// - false: EIP was attached. No-op for remainder of saga.
    async fn begin_detach_ip(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
        instance_id: InstanceUuid,
        kind: IpKind,
        creating_instance: bool,
    ) -> UpdateResult<Option<(ExternalIp, bool)>> {
        use nexus_db_schema::schema::external_ip::dsl;
        use nexus_db_schema::schema::external_ip::table;
        use nexus_db_schema::schema::instance::dsl as inst_dsl;
        use nexus_db_schema::schema::instance::table as inst_table;

        let safe_states = if creating_instance {
            &SAFE_TO_ATTACH_INSTANCE_STATES_CREATING[..]
        } else {
            &SAFE_TO_ATTACH_INSTANCE_STATES[..]
        };

        let query = Instance::detach_resource(
            instance_id.into_untyped_uuid(),
            ip_id,
            inst_table
                .into_boxed()
                .filter(inst_dsl::state.eq_any(safe_states))
                .filter(inst_dsl::migration_id.is_null()),
            table
                .into_boxed()
                .filter(dsl::state.eq(IpAttachState::Attached))
                .filter(dsl::kind.eq(kind)),
            diesel::update(dsl::external_ip).set((
                dsl::time_modified.eq(Utc::now()),
                dsl::state.eq(IpAttachState::Detaching),
            )),
        );

        let mut do_saga = true;
        query.detach_and_get_result_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map(Some)
        .or_else(|e: DetachError<ExternalIp, _, _>| Err(match e {
            DetachError::CollectionNotFound => {
                Error::not_found_by_id(
                    ResourceType::Instance,
                    &instance_id.into_untyped_uuid(),
                )
            },
            DetachError::ResourceNotFound => {
                if kind == IpKind::Ephemeral {
                    return Ok(None);
                } else {
                    Error::not_found_by_id(
                        ResourceType::FloatingIp,
                        &ip_id,
                    )
                }
            },
            DetachError::NoUpdate { resource, collection } => {
                let parent_match = resource.parent_id == Some(instance_id.into_untyped_uuid());
                match resource.state {
                    // Idempotent cases: already detached OR detaching from same instance.
                    IpAttachState::Detached => {
                        do_saga = false;
                        return Ok(Some(resource))
                    },
                    IpAttachState::Detaching if parent_match => return Ok(Some(resource)),
                    IpAttachState::Attached if !parent_match
                        => return Err(Error::invalid_request(&format!(
                        "{kind} IP is not attached to the target instance",
                    ))),
                    // User can reattempt depending on how the current saga unfolds.
                    IpAttachState::Attaching
                        | IpAttachState::Detaching => return Err(Error::unavail(&format!(
                        "tried to detach {kind} IP mid-attach/detach: \
                         detach will be safe to retry once operation on \
                         same IP resource completes"
                    ))),
                    IpAttachState::Attached => {},
                }

                if collection.migration_id.is_some() {
                    return Err(Error::unavail(&format!(
                        "tried to detach {kind} IP while instance was migrating: \
                         detach will be safe to retry once migrate completes"
                    )))
                }

                match collection.nexus_state {
                    state if SAFE_TO_ATTACH_INSTANCE_STATES.contains(&state) => {
                        Error::internal_error(&format!("failed to detach {kind} IP"))
                    },
                    state => Error::invalid_request(&format!(
                        "cannot detach {kind} IP from instance in {state} state"
                    )),
                }
            },
            DetachError::DatabaseError(e) => {
                public_error_from_diesel(e, ErrorHandler::Server)
            },

        }))
        .map(|eip| eip.map(|v| (v, do_saga)))
    }

    /// Deallocate the external IP address with the provided ID. This is a complete
    /// removal of the IP entry, in contrast with `begin_deallocate_ephemeral_ip`,
    /// and should only be used for SNAT entries or cleanup of short-lived ephemeral
    /// IPs on failure.
    ///
    /// To support idempotency, such as in saga operations, this method returns
    /// an extra boolean, rather than the usual `DeleteResult`. The meaning of
    /// return values are:
    /// - `Ok(true)`: The record was deleted during this call
    /// - `Ok(false)`: The record was already deleted, such as by a previous
    /// call
    /// - `Err(_)`: Any other condition, including a non-existent record.
    pub async fn deallocate_external_ip(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
    ) -> Result<bool, Error> {
        let conn = self.pool_connection_authorized(opctx).await?;
        let soft_delete_result = self
            .deallocate_external_ip_on_connection(&conn, ip_id)
            .await
            .map_err(|err| err.into_public_ignore_retries())?;

        // Squash `SoftDeleteResult::NotFound` into an error
        soft_delete_result
            .into_did_soft_delete_bool()
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Variant of [Self::deallocate_external_ip] which may be called from a
    /// transaction context and does not treat "row not found" as an error.
    pub(crate) async fn deallocate_external_ip_on_connection(
        &self,
        conn: &async_bb8_diesel::Connection<DbConnection>,
        ip_id: Uuid,
    ) -> Result<SoftDeleteResult, TransactionError<Error>> {
        use nexus_db_schema::schema::external_ip::dsl;
        let now = Utc::now();
        match diesel::update(dsl::external_ip)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::id.eq(ip_id))
            .set(dsl::time_deleted.eq(now))
            .check_if_exists::<ExternalIp>(ip_id)
            .execute_and_check(conn)
            .await
            .map(|r| r.status)
        {
            Ok(UpdateStatus::Updated) => {
                Ok(SoftDeleteResult::SoftDeleteApplied)
            }
            Ok(UpdateStatus::NotUpdatedButExists) => {
                Ok(SoftDeleteResult::AlreadySoftDeleted)
            }
            Err(DieselError::NotFound) => Ok(SoftDeleteResult::NotFound),
            Err(err) => Err(err.into()),
        }
    }

    /// Moves an instance's ephemeral IP from 'Attached' to 'Detaching'.
    ///
    /// To support idempotency, this method will succeed if the instance
    /// has no ephemeral IP or one is actively being removed. As a result,
    /// information on an actual `ExternalIp` is best-effort.
    pub async fn begin_deallocate_ephemeral_ip(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
        instance_id: InstanceUuid,
    ) -> Result<Option<ExternalIp>, Error> {
        let _ = LookupPath::new(opctx, self)
            .instance_id(instance_id.into_untyped_uuid())
            .lookup_for(authz::Action::Modify)
            .await?;

        self.begin_detach_ip(
            opctx,
            ip_id,
            instance_id,
            IpKind::Ephemeral,
            false,
        )
        .await
        .map(|res| res.map(|(ip, _do_saga)| ip))
    }

    /// Delete all non-floating IP addresses associated with the provided
    /// instance ID.
    ///
    /// This method returns the number of records deleted, rather than the usual
    /// `DeleteResult`. That's mostly useful for tests, but could be important
    /// if callers have some invariants they'd like to check.
    pub async fn deallocate_external_ip_by_instance_id(
        &self,
        opctx: &OpContext,
        instance_id: Uuid,
    ) -> Result<usize, Error> {
        use nexus_db_schema::schema::external_ip::dsl;
        let now = Utc::now();
        diesel::update(dsl::external_ip)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::is_service.eq(false))
            .filter(dsl::is_probe.eq(false))
            .filter(dsl::parent_id.eq(instance_id))
            .filter(dsl::kind.ne(IpKind::Floating))
            .set((
                dsl::time_deleted.eq(now),
                dsl::state.eq(IpAttachState::Detached),
            ))
            .execute_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Delete all external IP addresses associated with the provided probe
    /// ID.
    ///
    /// This method returns the number of records deleted, rather than the usual
    /// `DeleteResult`. That's mostly useful for tests, but could be important
    /// if callers have some invariants they'd like to check.
    pub async fn deallocate_external_ip_by_probe_id(
        &self,
        opctx: &OpContext,
        probe_id: Uuid,
    ) -> Result<usize, Error> {
        use nexus_db_schema::schema::external_ip::dsl;
        let now = Utc::now();
        diesel::update(dsl::external_ip)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::is_probe.eq(true))
            .filter(dsl::parent_id.eq(probe_id))
            .filter(dsl::kind.ne(IpKind::Ephemeral))
            .set(dsl::time_deleted.eq(now))
            .execute_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Detach an individual Floating IP address from their parent instance.
    ///
    /// As in `deallocate_external_ip_by_instance_id`, this method returns the
    /// number of records altered, rather than an `UpdateResult`.
    ///
    /// This method ignores ongoing state transitions, and is only safely
    /// usable from within the instance_delete saga.
    pub async fn detach_floating_ips_by_instance_id(
        &self,
        opctx: &OpContext,
        instance_id: Uuid,
    ) -> Result<usize, Error> {
        use nexus_db_schema::schema::external_ip::dsl;
        diesel::update(dsl::external_ip)
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::is_service.eq(false))
            .filter(dsl::parent_id.eq(instance_id))
            .filter(dsl::kind.eq(IpKind::Floating))
            .set((
                dsl::time_modified.eq(Utc::now()),
                dsl::parent_id.eq(Option::<Uuid>::None),
                dsl::state.eq(IpAttachState::Detached),
            ))
            .execute_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Fetch all external IP addresses of any kind for the provided instance
    /// in all attachment states.
    pub async fn instance_lookup_external_ips(
        &self,
        opctx: &OpContext,
        instance_id: InstanceUuid,
    ) -> LookupResult<Vec<ExternalIp>> {
        use nexus_db_schema::schema::external_ip::dsl;
        dsl::external_ip
            .filter(dsl::is_service.eq(false))
            .filter(dsl::is_probe.eq(false))
            .filter(dsl::parent_id.eq(instance_id.into_untyped_uuid()))
            .filter(dsl::time_deleted.is_null())
            .select(ExternalIp::as_select())
            .get_results_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Fetch the ephemeral IPs assigned to the provided instance.
    pub async fn instance_lookup_ephemeral_ips(
        &self,
        opctx: &OpContext,
        instance_id: InstanceUuid,
    ) -> LookupResult<InstanceEphemeralIps> {
        let mut result = InstanceEphemeralIps { v4: None, v6: None };
        for ip in self.instance_lookup_external_ips(opctx, instance_id).await? {
            if ip.kind == IpKind::Ephemeral {
                match ip.ip {
                    ipnetwork::IpNetwork::V4(_) => result.v4 = Some(ip),
                    ipnetwork::IpNetwork::V6(_) => result.v6 = Some(ip),
                }
            }
        }
        Ok(result)
    }

    /// Fetch all external IP addresses of any kind for the provided probe.
    pub async fn probe_lookup_external_ips(
        &self,
        opctx: &OpContext,
        probe_id: Uuid,
    ) -> LookupResult<Vec<ExternalIp>> {
        use nexus_db_schema::schema::external_ip::dsl;
        dsl::external_ip
            .filter(dsl::is_probe.eq(true))
            .filter(dsl::parent_id.eq(probe_id))
            .filter(dsl::time_deleted.is_null())
            .select(ExternalIp::as_select())
            .get_results_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Fetch all Floating IP addresses for the provided project.
    pub async fn floating_ips_list(
        &self,
        opctx: &OpContext,
        authz_project: &authz::Project,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<FloatingIp> {
        use nexus_db_schema::schema::floating_ip::dsl;

        opctx.authorize(authz::Action::ListChildren, authz_project).await?;

        match pagparams {
            PaginatedBy::Id(pagparams) => {
                paginated(dsl::floating_ip, dsl::id, &pagparams)
            }
            PaginatedBy::Name(pagparams) => paginated(
                dsl::floating_ip,
                dsl::name,
                &pagparams.map_name(|n| Name::ref_cast(n)),
            ),
        }
        .filter(dsl::project_id.eq(to_db_typed_uuid(authz_project.id())))
        .filter(dsl::time_deleted.is_null())
        .select(FloatingIp::as_select())
        .get_results_async(&*self.pool_connection_authorized(opctx).await?)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }

    /// Update a Floating IP
    pub async fn floating_ip_update(
        &self,
        opctx: &OpContext,
        authz_fip: &authz::FloatingIp,
        update: FloatingIpUpdate,
    ) -> UpdateResult<ExternalIp> {
        use nexus_db_schema::schema::external_ip::dsl;

        opctx.authorize(authz::Action::Modify, authz_fip).await?;

        diesel::update(dsl::external_ip)
            .filter(dsl::id.eq(authz_fip.id()))
            .filter(dsl::time_deleted.is_null())
            .set(update)
            .returning(ExternalIp::as_returning())
            .get_result_async(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByResource(authz_fip),
                )
            })
    }

    /// Delete a Floating IP, verifying first that it is not in use.
    pub async fn floating_ip_delete(
        &self,
        opctx: &OpContext,
        authz_fip: &authz::FloatingIp,
    ) -> DeleteResult {
        use nexus_db_schema::schema::external_ip::dsl;

        opctx.authorize(authz::Action::Delete, authz_fip).await?;

        let now = Utc::now();
        let result = diesel::update(dsl::external_ip)
            .filter(dsl::id.eq(authz_fip.id()))
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::parent_id.is_null())
            .filter(dsl::state.eq(IpAttachState::Detached))
            .set(dsl::time_deleted.eq(now))
            .check_if_exists::<ExternalIp>(authz_fip.id())
            .execute_and_check(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByResource(authz_fip),
                )
            })?;

        match result.status {
            // Verify this FIP is not attached to any instances/services.
            UpdateStatus::NotUpdatedButExists
                if result.found.parent_id.is_some() =>
            {
                Err(Error::invalid_request(
                    "Floating IP cannot be deleted while attached to an instance",
                ))
            }
            // Only remaining cause of `NotUpdated` is earlier soft-deletion.
            // Return success in this case to maintain idempotency.
            UpdateStatus::Updated | UpdateStatus::NotUpdatedButExists => Ok(()),
        }
    }

    /// Attaches a Floating IP address to an instance.
    ///
    /// This moves a floating IP into the 'attaching' state. Callers are
    /// responsible for calling `external_ip_complete_op` to finalise the
    /// IP in 'attached' state at saga completion.
    ///
    /// To better handle idempotent attachment, this method returns an
    /// additional bool:
    /// - true: EIP was detached or attaching. proceed with saga.
    /// - false: EIP was attached. No-op for remainder of saga.
    pub async fn floating_ip_begin_attach(
        &self,
        opctx: &OpContext,
        authz_fip: &authz::FloatingIp,
        ip_version: IpVersion,
        instance_id: InstanceUuid,
        creating_instance: bool,
    ) -> UpdateResult<(ExternalIp, bool)> {
        let (.., authz_instance) = LookupPath::new(opctx, self)
            .instance_id(instance_id.into_untyped_uuid())
            .lookup_for(authz::Action::Modify)
            .await?;

        opctx.authorize(authz::Action::Modify, authz_fip).await?;
        opctx.authorize(authz::Action::Modify, &authz_instance).await?;

        self.begin_attach_ip(
            opctx,
            authz_fip.id(),
            instance_id,
            ip_version,
            IpKind::Floating,
            creating_instance,
        )
        .await
        .and_then(|v| {
            v.ok_or_else(|| {
                Error::internal_error(
                    "floating IP should never return `None` from begin_attach",
                )
            })
        })
    }

    /// Detaches a Floating IP address from an instance.
    ///
    /// This moves a floating IP into the 'detaching' state. Callers are
    /// responsible for calling `external_ip_complete_op` to finalise the
    /// IP in 'detached' state at saga completion.
    ///
    /// To better handle idempotent detachment, this method returns an
    /// additional bool:
    /// - true: EIP was attached or detaching. proceed with saga.
    /// - false: EIP was detached. No-op for remainder of saga.
    pub async fn floating_ip_begin_detach(
        &self,
        opctx: &OpContext,
        authz_fip: &authz::FloatingIp,
        instance_id: InstanceUuid,
        creating_instance: bool,
    ) -> UpdateResult<(ExternalIp, bool)> {
        let (.., authz_instance) = LookupPath::new(opctx, self)
            .instance_id(instance_id.into_untyped_uuid())
            .lookup_for(authz::Action::Modify)
            .await?;

        opctx.authorize(authz::Action::Modify, authz_fip).await?;
        opctx.authorize(authz::Action::Modify, &authz_instance).await?;

        self.begin_detach_ip(
            opctx,
            authz_fip.id(),
            instance_id,
            IpKind::Floating,
            creating_instance,
        )
        .await
        .and_then(|v| {
            v.ok_or_else(|| {
                Error::internal_error(
                    "floating IP should never return `None` from begin_detach",
                )
            })
        })
    }

    /// Move an external IP from a transitional state (attaching, detaching)
    /// to its intended end state.
    ///
    /// Returns the number of rows modified, this may be zero on:
    ///  - instance delete by another saga
    ///  - saga action rerun
    ///
    /// This is valid in both cases for idempotency.
    pub async fn external_ip_complete_op(
        &self,
        opctx: &OpContext,
        ip_id: Uuid,
        ip_kind: IpKind,
        expected_state: IpAttachState,
        target_state: IpAttachState,
    ) -> Result<usize, Error> {
        use nexus_db_schema::schema::external_ip::dsl;

        if matches!(
            expected_state,
            IpAttachState::Attached | IpAttachState::Detached
        ) {
            return Err(Error::internal_error(&format!(
                "{expected_state:?} is not a valid transition state for attach/detach"
            )));
        }

        let part_out = diesel::update(dsl::external_ip)
            .filter(dsl::id.eq(ip_id))
            .filter(dsl::time_deleted.is_null())
            .filter(dsl::state.eq(expected_state));

        let now = Utc::now();
        let conn = self.pool_connection_authorized(opctx).await?;
        match (ip_kind, expected_state, target_state) {
            (IpKind::SNat, _, _) => {
                return Err(Error::internal_error(
                    "SNAT should not be removed via `external_ip_complete_op`, \
                    use `deallocate_external_ip`",
                ));
            }

            (IpKind::Ephemeral, _, IpAttachState::Detached) => {
                part_out
                    .set((
                        dsl::parent_id.eq(Option::<Uuid>::None),
                        dsl::time_modified.eq(now),
                        dsl::time_deleted.eq(now),
                        dsl::state.eq(target_state),
                    ))
                    .execute_async(&*conn)
                    .await
            }

            (IpKind::Floating, _, IpAttachState::Detached) => {
                part_out
                    .set((
                        dsl::parent_id.eq(Option::<Uuid>::None),
                        dsl::time_modified.eq(now),
                        dsl::state.eq(target_state),
                    ))
                    .execute_async(&*conn)
                    .await
            }

            // Attaching->Attached gets separate logic because we choose to fail
            // and unwind on instance delete. This covers two cases:
            // - External IP is deleted.
            // - Floating IP is suddenly `detached`.
            (_, IpAttachState::Attaching, IpAttachState::Attached) => {
                return part_out
                    .set((
                        dsl::time_modified.eq(Utc::now()),
                        dsl::state.eq(target_state),
                    ))
                    .check_if_exists::<ExternalIp>(ip_id)
                    .execute_and_check(
                        &*self.pool_connection_authorized(opctx).await?,
                    )
                    .await
                    .map_err(|e| {
                        public_error_from_diesel(e, ErrorHandler::Server)
                    })
                    .and_then(|r| match r.status {
                        UpdateStatus::Updated => Ok(1),
                        UpdateStatus::NotUpdatedButExists
                            if r.found.state == IpAttachState::Detached
                                || r.found.time_deleted.is_some() =>
                        {
                            Err(Error::internal_error(
                                "unwinding due to concurrent instance delete",
                            ))
                        }
                        UpdateStatus::NotUpdatedButExists => Ok(0),
                    });
            }

            // Unwind from failed detach.
            (_, _, IpAttachState::Attached) => {
                part_out
                    .set((
                        dsl::time_modified.eq(Utc::now()),
                        dsl::state.eq(target_state),
                    ))
                    .execute_async(&*conn)
                    .await
            }
            _ => return Err(Error::internal_error("unreachable")),
        }
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::datastore::multicast::range::MulticastRange;
    use crate::db::pub_test_utils::TestDatabase;
    use crate::db::pub_test_utils::helpers::{
        create_project, create_service_ip_pool, create_stopped_instance_record,
    };
    use nexus_db_model::IpPoolResourceType;
    use nexus_db_model::IpVersion;
    use nexus_db_model::{Generation, IpPoolAssignment, Ipv4Net, Ipv6Net};
    use nexus_db_model::{
        IncompleteIpPoolResource, IncompleteNetworkInterface, IncompleteVpc,
        VpcSubnet,
    };
    use nexus_db_model::{IpPool, VpcSubnetIdentity};
    use nexus_types::deployment::OmicronZoneExternalFloatingIp;
    use nexus_types::deployment::OmicronZoneExternalSnatIp;
    use nexus_types::external_api::instance::PrivateIpStackCreate;
    use nexus_types::external_api::vpc;
    use nexus_types::identity::Resource;
    use omicron_common::address::IpRange;
    use omicron_common::address::Ipv4Range;
    use omicron_common::address::NUM_SOURCE_NAT_PORTS;
    use omicron_common::api::external::{
        self, IdentityMetadataCreateParams, LookupType,
    };
    use omicron_test_utils::dev;
    use omicron_uuid_kinds::ExternalIpUuid;
    use sled_agent_types::inventory::SourceNatConfigGeneric;
    use std::collections::BTreeSet;
    use std::net::Ipv4Addr;

    async fn read_all_service_ips(
        datastore: &DataStore,
        opctx: &OpContext,
    ) -> Vec<ExternalIp> {
        let all_batched = datastore
            .external_ip_list_service_all_batched(opctx)
            .await
            .expect("failed to fetch all service IPs batched");
        let all_paginated = datastore
            .external_ip_list_service_all(opctx, &DataPageParams::max_page())
            .await
            .expect("failed to fetch all service IPs paginated");
        assert_eq!(all_batched, all_paginated);
        all_batched
    }

    #[tokio::test]
    async fn test_service_ip_list() {
        let logctx = dev::test_setup_log("test_service_ip_list");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // A system-service IP pool must exist for listing service IPs to
        // authorize against.
        let service_pool = create_service_ip_pool(
            opctx,
            &datastore,
            "oxide-service-pool-v4",
            external::IpVersion::V4,
        )
        .await;

        // No IPs, to start
        let ips = read_all_service_ips(&datastore, opctx).await;
        assert_eq!(ips, vec![]);

        // Set up service IP pool range
        let ip_range = IpRange::try_from((
            Ipv4Addr::new(10, 0, 0, 1),
            Ipv4Addr::new(10, 0, 0, 10),
        ))
        .unwrap();
        datastore
            .ip_pool_add_range(
                opctx,
                &service_pool.authz_pool,
                &service_pool.db_pool,
                &ip_range,
            )
            .await
            .expect("add range to service ip pool");

        // Allocate a bunch of fake service IPs.
        let mut external_ips = Vec::new();
        let mut allocate_snat = false; // flip-flop between regular and snat
        for ip in ip_range.iter() {
            let external_ip = if allocate_snat {
                OmicronZoneExternalIp::Snat(OmicronZoneExternalSnatIp {
                    id: ExternalIpUuid::new_v4(),
                    snat_cfg: SourceNatConfigGeneric::new(
                        ip,
                        0,
                        NUM_SOURCE_NAT_PORTS - 1,
                    )
                    .unwrap(),
                })
            } else {
                OmicronZoneExternalIp::Floating(OmicronZoneExternalFloatingIp {
                    id: ExternalIpUuid::new_v4(),
                    ip,
                })
            };
            let external_ip = datastore
                .external_ip_allocate_omicron_zone(
                    opctx,
                    OmicronZoneUuid::new_v4(),
                    ZoneKind::Nexus,
                    external_ip,
                )
                .await
                .expect("failed to allocate service IP");
            external_ips.push(external_ip);
            allocate_snat = !allocate_snat;
        }
        external_ips.sort_by_key(|ip| ip.id);

        // Ensure we see them all.
        let ips = read_all_service_ips(&datastore, opctx).await;
        assert_eq!(ips, external_ips);

        // Deallocate a few, and ensure we don't see them anymore.
        let mut removed_ip_ids = BTreeSet::new();
        for (i, external_ip) in external_ips.iter().enumerate() {
            if i % 3 == 0 {
                let id = external_ip.id;
                datastore
                    .deallocate_external_ip(opctx, id)
                    .await
                    .expect("failed to deallocate IP");
                removed_ip_ids.insert(id);
            }
        }

        // Check that we removed at least one, then prune them from our list of
        // expected IPs.
        assert!(!removed_ip_ids.is_empty());
        external_ips.retain(|ip| !removed_ip_ids.contains(&ip.id));

        // Ensure we see them all remaining IPs.
        let ips = read_all_service_ips(&datastore, opctx).await;
        assert_eq!(ips, external_ips);

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn test_deallocate_external_ip_is_idempotent() {
        let logctx =
            dev::test_setup_log("test_deallocate_external_ip_is_idempotent");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        // Set up an service IP pool range with one IP in it.
        let ip = Ipv4Addr::new(10, 0, 0, 1);
        let ip_range = IpRange::try_from((ip, ip)).unwrap();
        let service_pool = create_service_ip_pool(
            opctx,
            &datastore,
            "oxide-service-pool-v4",
            external::IpVersion::V4,
        )
        .await;
        datastore
            .ip_pool_add_range(
                opctx,
                &service_pool.authz_pool,
                &service_pool.db_pool,
                &ip_range,
            )
            .await
            .expect("add range to service ip pool");

        // Allocate that IP to a fake Nexus.
        let external_ip =
            OmicronZoneExternalIp::Floating(OmicronZoneExternalFloatingIp {
                id: ExternalIpUuid::new_v4(),
                ip: ip.into(),
            });
        let external_ip = datastore
            .external_ip_allocate_omicron_zone(
                opctx,
                OmicronZoneUuid::new_v4(),
                ZoneKind::Nexus,
                external_ip,
            )
            .await
            .expect("failed to allocate service IP");

        // Ensure we see them it.
        let read_ips = read_all_service_ips(&datastore, opctx).await;
        assert_eq!(read_ips, vec![external_ip.clone()]);

        // We should be able to delete twice, and be told that the first delete
        // modified the row and the second did not.
        let conn = datastore
            .pool_connection_for_tests()
            .await
            .expect("got connection for tests");
        let first_deleted = datastore
            .deallocate_external_ip_on_connection(&conn, external_ip.id)
            .await
            .expect("deleted IP");
        assert_eq!(
            first_deleted,
            SoftDeleteResult::SoftDeleteApplied,
            "first delete removed IP"
        );

        // It should be gone after the first delete.
        let read_ips = read_all_service_ips(&datastore, opctx).await;
        assert_eq!(read_ips, Vec::new());

        let second_deleted = datastore
            .deallocate_external_ip_on_connection(&conn, external_ip.id)
            .await
            .expect("deleted IP");
        assert_eq!(
            second_deleted,
            SoftDeleteResult::AlreadySoftDeleted,
            "second delete did nothing"
        );

        // Attempting to delete a nonexist record should report that fact.
        let bogus_id = Uuid::new_v4();
        let bogus_delete_result = datastore
            .deallocate_external_ip_on_connection(&conn, bogus_id)
            .await
            .expect("bogus delete did nothing");
        assert_eq!(
            bogus_delete_result,
            SoftDeleteResult::NotFound,
            "bogus delete should not have found a matching row"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Test that ephemeral IP allocation uses unicast default pool, not
    /// multicast. When only a multicast default pool exists, allocation
    /// should fail. When a unicast default pool exists, allocation should
    /// succeed and use that pool.
    #[tokio::test]
    async fn test_ephemeral_ip_uses_unicast_default_not_multicast() {
        let logctx = dev::test_setup_log(
            "test_ephemeral_ip_uses_unicast_default_not_multicast",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let authz_silo = opctx.authn.silo_required().unwrap();

        // Create a project and instance
        let (authz_project, _project) =
            create_project(&opctx, &datastore, "test-project").await;
        let instance_id = create_stopped_instance_record(
            &opctx,
            &datastore,
            &authz_project,
            "test-instance",
        )
        .await;

        // Create a multicast default pool first
        let multicast_pool = datastore
            .ip_pool_create(
                &opctx,
                IpPool::new_multicast(
                    &IdentityMetadataCreateParams {
                        name: "multicast-default".parse().unwrap(),
                        description: "Multicast default pool".to_string(),
                    },
                    IpVersion::V4,
                    IpPoolAssignment::Silos,
                ),
            )
            .await
            .expect("Should create multicast pool");

        // Add a range to multicast pool
        let multicast_range = IpRange::V4(
            Ipv4Range::new(
                Ipv4Addr::new(224, 10, 1, 1),
                Ipv4Addr::new(224, 10, 1, 254),
            )
            .unwrap(),
        );
        let authz_multicast_pool = authz::IpPool::new(
            authz::FLEET,
            multicast_pool.id(),
            LookupType::ById(multicast_pool.id()),
        );
        datastore
            .ip_pool_add_multicast_range(
                &opctx,
                &authz_multicast_pool,
                &multicast_pool,
                &MulticastRange::new(&multicast_range).unwrap(),
            )
            .await
            .expect("Should add multicast range");

        // Link multicast pool to silo as default
        datastore
            .ip_pool_link_silo(
                &opctx,
                IncompleteIpPoolResource {
                    ip_pool_id: multicast_pool.id(),
                    resource_type: IpPoolResourceType::Silo,
                    resource_id: authz_silo.id().into_untyped_uuid(),
                    is_default: true,
                },
            )
            .await
            .expect("Should link multicast pool");

        // Try to allocate ephemeral IP (using instance_id created above)
        let ip_id = Uuid::new_v4();
        let res = datastore
            .allocate_instance_ephemeral_ip(
                &opctx,
                ip_id,
                instance_id,
                None, // No specific pool - use default
                None, // No specific IP version
                true, // creating instance
            )
            .await;

        // Should fail because no unicast default pool exists
        assert!(
            res.is_err(),
            "Ephemeral IP allocation should fail without unicast default pool"
        );

        // Now create a unicast default pool
        let unicast_pool = datastore
            .ip_pool_create(
                &opctx,
                IpPool::new(
                    &IdentityMetadataCreateParams {
                        name: "unicast-default".parse().unwrap(),
                        description: "Unicast default pool".to_string(),
                    },
                    IpVersion::V4,
                    IpPoolAssignment::Silos,
                ),
            )
            .await
            .expect("Should create unicast pool");

        // Add a range to unicast pool
        let unicast_range = IpRange::V4(
            Ipv4Range::new(
                Ipv4Addr::new(10, 0, 0, 1),
                Ipv4Addr::new(10, 0, 0, 254),
            )
            .unwrap(),
        );
        let authz_unicast_pool = authz::IpPool::new(
            authz::FLEET,
            unicast_pool.id(),
            LookupType::ById(unicast_pool.id()),
        );
        datastore
            .ip_pool_add_range(
                &opctx,
                &authz_unicast_pool,
                &unicast_pool,
                &unicast_range,
            )
            .await
            .expect("Should add unicast range");

        // Link unicast pool to silo as default
        datastore
            .ip_pool_link_silo(
                &opctx,
                IncompleteIpPoolResource {
                    ip_pool_id: unicast_pool.id(),
                    resource_type: IpPoolResourceType::Silo,
                    resource_id: authz_silo.id().into_untyped_uuid(),
                    is_default: true,
                },
            )
            .await
            .expect("Should link unicast pool");

        // NOTE: When we create a stopped instance, as above, we do that with
        // `project_create_instance()`, rather than the normal saga that creates
        // instances. That means we get no NIC for the instance. As part of
        // #9508, we added verification that an instane's primary NIC can handle
        // traffic when attaching an external IP, e.g., that it has a VPC
        // private IPv4 address when attaching an external IPv4 address.
        //
        // That check will fail if we do not create the NIC for this instance
        // first, so do that now. There's a _lot_ of boilerplate, since nothing
        // exists yet.
        let (_silo, project, authz_instance, _db_instance) =
            LookupPath::new(opctx, datastore)
                .instance_id(instance_id.into_untyped_uuid())
                .fetch_for(authz::Action::CreateChild)
                .await
                .unwrap();
        let (authz_vpc, _vpc) = datastore
            .project_create_vpc(
                opctx,
                &project,
                IncompleteVpc::new(
                    Uuid::new_v4(),
                    project.id(),
                    Uuid::new_v4(),
                    vpc::VpcCreate {
                        identity: IdentityMetadataCreateParams {
                            name: "default".parse().unwrap(),
                            description: String::new(),
                        },
                        ipv6_prefix: Some("fd00::/48".parse().unwrap()),
                        dns_name: "foo".parse().unwrap(),
                        defaults: None,
                    },
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let (authz_subnet, db_subnet) = datastore
            .vpc_create_subnet(
                opctx,
                &authz_vpc,
                VpcSubnet {
                    identity: VpcSubnetIdentity {
                        id: Uuid::new_v4(),
                        name: Name("default".parse().unwrap()),
                        description: String::new(),
                        time_created: Utc::now(),
                        time_modified: Utc::now(),
                        time_deleted: None,
                    },
                    vpc_id: authz_vpc.id(),
                    rcgen: Generation(
                        omicron_generation_kinds::Generation::new(),
                    ),
                    ipv4_block: Ipv4Net("192.168.1.0/24".parse().unwrap()),
                    ipv6_block: Ipv6Net("fd00::/64".parse().unwrap()),
                    custom_router_id: None,
                },
            )
            .await
            .unwrap();
        let _nic = datastore
            .instance_create_network_interface(
                opctx,
                &authz_subnet,
                &authz_instance,
                IncompleteNetworkInterface::new_instance(
                    Uuid::new_v4(),
                    instance_id,
                    db_subnet,
                    IdentityMetadataCreateParams {
                        name: "net0".parse().unwrap(),
                        description: String::new(),
                    },
                    PrivateIpStackCreate::auto_dual_stack(),
                )
                .unwrap(),
            )
            .await
            .expect("Failed to create NIC for instance");

        // Now ephemeral IP allocation should succeed
        let ip_id = Uuid::new_v4();
        let (ephemeral_ip, _) = datastore
            .allocate_instance_ephemeral_ip(
                &opctx,
                ip_id,
                instance_id,
                None, // No specific pool - use default
                None, // No specific IP version, but just 1 default pool
                true, // creating instance
            )
            .await
            .expect("Ephemeral IP allocation should succeed with unicast default pool");

        // Verify the IP came from the unicast pool (10.0.0.x range)
        let ip_addr = ephemeral_ip.ip.ip();
        assert!(
            matches!(ip_addr, std::net::IpAddr::V4(v4) if v4.octets()[0] == 10),
            "Ephemeral IP {ip_addr} should be from unicast pool (10.0.0.x), not multicast"
        );

        // Verify the IP is associated with the unicast pool
        assert_eq!(
            ephemeral_ip.ip_pool_id,
            unicast_pool.id(),
            "Ephemeral IP should be from unicast pool"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    /// Test that floating IP allocation uses unicast default pool, not
    /// multicast. When only a multicast default pool exists, allocation
    /// should fail. When a unicast default pool exists, allocation should
    /// succeed and use that pool.
    #[tokio::test]
    async fn test_floating_ip_uses_unicast_default_not_multicast() {
        let logctx = dev::test_setup_log(
            "test_floating_ip_uses_unicast_default_not_multicast",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let (opctx, datastore) = (db.opctx(), db.datastore());

        let authz_silo = opctx.authn.silo_required().unwrap();

        // Create a project for our floating IP
        let (_authz_project, project) =
            create_project(&opctx, &datastore, "test-project").await;

        // Create a multicast default pool first
        let multicast_pool = datastore
            .ip_pool_create(
                &opctx,
                IpPool::new_multicast(
                    &IdentityMetadataCreateParams {
                        name: "multicast-default".parse().unwrap(),
                        description: "Multicast default pool".to_string(),
                    },
                    IpVersion::V4,
                    IpPoolAssignment::Silos,
                ),
            )
            .await
            .expect("Should create multicast pool");

        // Add a range to multicast pool
        let multicast_range = IpRange::V4(
            Ipv4Range::new(
                Ipv4Addr::new(224, 10, 1, 1),
                Ipv4Addr::new(224, 10, 1, 254),
            )
            .unwrap(),
        );
        let authz_multicast_pool = authz::IpPool::new(
            authz::FLEET,
            multicast_pool.id(),
            LookupType::ById(multicast_pool.id()),
        );
        datastore
            .ip_pool_add_multicast_range(
                &opctx,
                &authz_multicast_pool,
                &multicast_pool,
                &MulticastRange::new(&multicast_range).unwrap(),
            )
            .await
            .expect("Should add multicast range");

        // Link multicast pool to silo as default
        datastore
            .ip_pool_link_silo(
                &opctx,
                IncompleteIpPoolResource {
                    ip_pool_id: multicast_pool.id(),
                    resource_type: IpPoolResourceType::Silo,
                    resource_id: authz_silo.id().into_untyped_uuid(),
                    is_default: true,
                },
            )
            .await
            .expect("Should link multicast pool");

        // Try to allocate floating IP from default pool (no pool, no IP version)
        let res = datastore
            .allocate_floating_ip(
                &opctx,
                project.id(),
                IdentityMetadataCreateParams {
                    name: "my-floating-ip".parse().unwrap(),
                    description: "A floating IP".to_string(),
                },
                FloatingIpAllocation::Auto { pool: None, ip_version: None },
            )
            .await;

        // This should fail because no unicast default pool exists
        assert!(
            res.is_err(),
            "Floating IP allocation should fail without unicast default pool"
        );

        // Now create a unicast default pool
        let unicast_pool = datastore
            .ip_pool_create(
                &opctx,
                IpPool::new(
                    &IdentityMetadataCreateParams {
                        name: "unicast-default".parse().unwrap(),
                        description: "Unicast default pool".to_string(),
                    },
                    IpVersion::V4,
                    IpPoolAssignment::Silos,
                ),
            )
            .await
            .expect("Should create unicast pool");

        // Add a range to unicast pool
        let unicast_range = IpRange::V4(
            Ipv4Range::new(
                Ipv4Addr::new(10, 0, 0, 1),
                Ipv4Addr::new(10, 0, 0, 254),
            )
            .unwrap(),
        );
        let authz_unicast_pool = authz::IpPool::new(
            authz::FLEET,
            unicast_pool.id(),
            LookupType::ById(unicast_pool.id()),
        );
        datastore
            .ip_pool_add_range(
                &opctx,
                &authz_unicast_pool,
                &unicast_pool,
                &unicast_range,
            )
            .await
            .expect("Should add unicast range");

        // Link unicast pool to silo as default
        datastore
            .ip_pool_link_silo(
                &opctx,
                IncompleteIpPoolResource {
                    ip_pool_id: unicast_pool.id(),
                    resource_type: IpPoolResourceType::Silo,
                    resource_id: authz_silo.id().into_untyped_uuid(),
                    is_default: true,
                },
            )
            .await
            .expect("Should link unicast pool");

        // Now floating IP allocation from default pool should succeed
        let floating_ip = datastore
            .allocate_floating_ip(
                &opctx,
                project.id(),
                IdentityMetadataCreateParams {
                    name: "my-floating-ip".parse().unwrap(),
                    description: "A floating IP".to_string(),
                },
                FloatingIpAllocation::Auto { pool: None, ip_version: None },
            )
            .await
            .expect("Floating IP allocation should succeed with unicast default pool");

        // Verify the IP came from the unicast pool (10.0.0.x range)
        let ip_addr = floating_ip.ip.ip();
        assert!(
            matches!(ip_addr, std::net::IpAddr::V4(v4) if v4.octets()[0] == 10),
            "Floating IP {ip_addr} should be from unicast pool (10.0.0.x), not multicast"
        );

        // Verify the IP is associated with the unicast pool
        assert_eq!(
            floating_ip.ip_pool_id,
            unicast_pool.id(),
            "Floating IP should be from unicast pool"
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    // This test exhaustively looks at every per-row CHECK constraint on the
    // `external_ip` table.
    //
    // These constraints have grown over time, and are fairly complicated
    // because we store IPs for services and instances, of several different
    // kinds and attachment states. Here, we write out all the combinations that
    // we expect to be _valid_ explicitly; assert that's true; and then every
    // other combination generates a CHECK violation error from the database.
    #[tokio::test]
    async fn all_external_ip_check_constraints() {
        use crate::db::model::IpAttachState::*;
        use crate::db::model::IpKind::*;
        use diesel::result::DatabaseErrorKind::CheckViolation;
        use diesel::result::Error::DatabaseError;
        use nexus_db_schema::schema::external_ip::dsl;

        let logctx = dev::test_setup_log("all_external_ip_check_constraints");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let now = Utc::now();

        // What we expect each row to result in.
        enum Expect {
            Valid,
            CheckViolation,
        }

        // Create a big subnet for everything, so we have lots of addresses.
        let subnet = ipnetwork::IpNetwork::new(
            IpAddr::from(Ipv4Addr::new(10, 0, 0, 0)),
            8,
        )
        .unwrap();
        let mut addresses = subnet.iter();

        // Create a template record, which we fill in with the parameters under
        // test.
        let template = ExternalIp {
            id: Uuid::new_v4(),
            name: None,
            description: None,
            time_created: now,
            time_modified: now,
            time_deleted: None,
            ip_pool_id: Uuid::new_v4(),
            ip_pool_range_id: Uuid::new_v4(),
            is_service: false,
            parent_id: None,
            kind: SNat,
            ip: addresses.next().unwrap().into(),
            first_port: 0.try_into().unwrap(),
            last_port: 10.try_into().unwrap(),
            project_id: None,
            state: Detached,
            is_probe: false,
        };

        // The space we're testing.
        let kinds = [Floating, Ephemeral, SNat];
        let services = [false, true];
        let present = [false, true];
        let states = [Attached, Detached];

        // Try every combination
        for (
            i,
            (
                &kind,
                &is_service,
                &has_name,
                &has_description,
                &has_parent,
                &has_project,
                &state,
            ),
        ) in itertools::iproduct!(
            &kinds, &services, &present, // has a name
            &present, // has a description,
            &present, // has a parent ID
            &present, // has a project ID
            &states,
        )
        .enumerate()
        {
            let expect = match (
                kind,
                is_service,
                has_name,
                has_description,
                has_parent,
                has_project,
                state,
            ) {
                // Instance Floating:
                //
                // - Must have a name, description, and project
                // - If it's attached, it must have a parent
                // - If it's detached, it may or may not have a parent.
                (Floating, false, true, true, true, true, Attached) => {
                    Expect::Valid
                }
                (Floating, false, true, true, true, true, Detached) => {
                    Expect::Valid
                }
                (Floating, false, true, true, false, true, Detached) => {
                    Expect::Valid
                }

                // Service Floating:
                //
                // - Must have a name and description
                // - Must not have a project
                // - If it's attached, it must have a parent
                // - If it's detached, it may or may not have a parent
                (Floating, true, true, true, true, false, Attached) => {
                    Expect::Valid
                }
                (Floating, true, true, true, true, false, Detached) => {
                    Expect::Valid
                }
                (Floating, true, true, true, false, false, Detached) => {
                    Expect::Valid
                }

                // Instance Ephemeral:
                //
                // - Must not have a name, description, or project
                // - If it's attached, it must have a parent
                // - If it's detached, it may or may not have a parent
                //
                // Note that service Ephemeral IPs are not valid at all, so
                // should raise a check violation.
                (Ephemeral, false, false, false, true, false, Attached) => {
                    Expect::Valid
                }
                (Ephemeral, false, false, false, true, false, Detached) => {
                    Expect::Valid
                }
                (Ephemeral, false, false, false, false, false, Detached) => {
                    Expect::Valid
                }

                // Instance SNAT:
                //
                // - Must not have a name, description, or project
                // - Must always have a parent, regardless of attach state
                //
                // NOTE: We don't support detached SNAT IPs today, but that's an
                // application check, not a DB check.
                (SNat, false, false, false, true, false, Attached) => {
                    Expect::Valid
                }
                (SNat, false, false, false, true, false, Detached) => {
                    Expect::Valid
                }

                // Service SNAT:
                //
                // - Must have a name and description
                // - Must not have a project
                // - Must have a parent
                //
                // NOTE: We don't support detached SNAT IPs today, but that's an
                // application check, not a DB check.
                (SNat, true, true, true, true, false, Attached) => {
                    Expect::Valid
                }
                (SNat, true, true, true, true, false, Detached) => {
                    Expect::Valid
                }

                // Everything else is a CHECK violation.
                _ => Expect::CheckViolation,
            };

            // Build and insert the row.
            let to_insert = ExternalIp {
                id: Uuid::new_v4(),
                ip: addresses.next().unwrap().into(),
                name: has_name.then(|| {
                    nexus_db_model::Name(format!("eip-{i}").parse().unwrap())
                }),
                description: has_description.then(|| format!("eip {i}")),
                parent_id: has_parent.then(Uuid::new_v4),
                project_id: has_project.then(|| ProjectUuid::new_v4().into()),
                is_service,
                kind,
                state,
                ..template
            };

            let result = diesel::insert_into(dsl::external_ip)
                .values(to_insert.clone())
                .execute_async(&*conn)
                .await;

            match expect {
                Expect::Valid => {
                    if let Err(e) = &result {
                        panic!(
                            "Expected to insert a valid IP row, but it failed\n\
                            row: {to_insert:#?}\nerror: {e:#?}"
                        );
                    }
                }
                Expect::CheckViolation => {
                    let Err(DatabaseError(CheckViolation, _)) = &result else {
                        panic!(
                            "Expected a CHECK violation inserting IP row, but \
                            got something else.\nrow: {to_insert:#?}\n\
                            result: {result:#?}",
                        );
                    };
                }
            }
        }

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn at_most_one_ephemeral_ip_per_instance_per_version() {
        use diesel::result::DatabaseErrorKind::UniqueViolation;
        use diesel::result::Error::DatabaseError;
        use nexus_db_model::IpKind;
        use nexus_db_schema::schema::external_ip::dsl;

        let logctx = dev::test_setup_log(
            "at_most_one_ephemeral_ip_per_instance_per_version",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let now = Utc::now();
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            name: None,
            description: None,
            time_created: now,
            time_modified: now,
            time_deleted: None,
            ip_pool_id: Uuid::new_v4(),
            ip_pool_range_id: Uuid::new_v4(),
            is_service: false,
            parent_id: Some(Uuid::new_v4()),
            kind: IpKind::Ephemeral,
            ip: "10.0.0.1".parse().unwrap(),
            first_port: 0.try_into().unwrap(),
            last_port: 10.try_into().unwrap(),
            project_id: None,
            state: IpAttachState::Attached,
            is_probe: false,
        };

        diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await
            .unwrap();

        // Inserting another Ephemeral for the same instance should fail.
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            ip: "10.0.0.2".parse().unwrap(),
            ..eip
        };
        let result = diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await;
        let Err(DatabaseError(UniqueViolation, info)) = &result else {
            panic!(
                "Expected a UNIQUE violation inserting a second Ephemeral \
                IP for the same instance.\nrow: {eip:#?}\nresult: {result:#?}",
            );
        };
        assert_eq!(
            info.constraint_name().unwrap(),
            "one_ephemeral_ip_per_instance_per_version",
        );

        // But another of a different version is fine.
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            ip: "fd00::1".parse().unwrap(),
            ..eip
        };
        let result = diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await;
        let Ok(_) = &result else {
            panic!(
                "Expected to be able to insert a second Ephemeral IP \
                for the same instance, with a different IP version. \n\
                row: {eip:#?}\nresult: {result:#?}",
            );
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn ensure_unique_service_floating_ip_names() {
        use diesel::result::DatabaseErrorKind::UniqueViolation;
        use diesel::result::Error::DatabaseError;
        use nexus_db_model::IpKind;
        use nexus_db_schema::schema::external_ip::dsl;

        let logctx =
            dev::test_setup_log("ensure_unique_service_floating_ip_names");
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let now = Utc::now();
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            name: Some(nexus_db_model::Name("foo".parse().unwrap())),
            description: Some(String::new()),
            time_created: now,
            time_modified: now,
            time_deleted: None,
            ip_pool_id: Uuid::new_v4(),
            ip_pool_range_id: Uuid::new_v4(),
            is_service: true,
            parent_id: Some(Uuid::new_v4()),
            kind: IpKind::Floating,
            ip: "10.0.0.1".parse().unwrap(),
            first_port: 0.try_into().unwrap(),
            last_port: 10.try_into().unwrap(),
            project_id: None,
            state: IpAttachState::Attached,
            is_probe: false,
        };

        diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await
            .unwrap();

        // Inserting another service Floating IP with the same name should fail.
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            ip: "10.0.0.2".parse().unwrap(),
            ..eip
        };
        let result = diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await;
        let Err(DatabaseError(UniqueViolation, info)) = &result else {
            panic!(
                "Expected a UNIQUE violation inserting a second service Floating \
                IP with the same name.\nrow: {eip:#?}\nresult: {result:#?}",
            );
        };
        assert_eq!(
            info.constraint_name().unwrap(),
            "lookup_floating_ip_by_name",
        );

        db.terminate().await;
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn ensure_unique_instance_floating_ip_names_within_a_project() {
        use diesel::result::DatabaseErrorKind::UniqueViolation;
        use diesel::result::Error::DatabaseError;
        use nexus_db_model::IpKind;
        use nexus_db_schema::schema::external_ip::dsl;

        let logctx = dev::test_setup_log(
            "ensure_unique_instance_floating_ip_names_within_a_project",
        );
        let db = TestDatabase::new_with_datastore(&logctx.log).await;
        let datastore = db.datastore();
        let conn = datastore.pool_connection_for_tests().await.unwrap();
        let now = Utc::now();
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            name: Some(nexus_db_model::Name("foo".parse().unwrap())),
            description: Some(String::new()),
            time_created: now,
            time_modified: now,
            time_deleted: None,
            ip_pool_id: Uuid::new_v4(),
            ip_pool_range_id: Uuid::new_v4(),
            is_service: false,
            parent_id: Some(Uuid::new_v4()),
            kind: IpKind::Floating,
            ip: "10.0.0.1".parse().unwrap(),
            first_port: 0.try_into().unwrap(),
            last_port: 10.try_into().unwrap(),
            project_id: Some(ProjectUuid::new_v4().into()),
            state: IpAttachState::Attached,
            is_probe: false,
        };

        diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await
            .unwrap();

        // Inserting another instance Floating IP with the same name in the same
        // project should fail.
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            ip: "10.0.0.2".parse().unwrap(),
            ..eip
        };
        let result = diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await;
        let Err(DatabaseError(UniqueViolation, info)) = &result else {
            panic!(
                "Expected a UNIQUE violation inserting a second service Floating \
                IP with the same name.\nrow: {eip:#?}\nresult: {result:#?}",
            );
        };
        assert_eq!(
            info.constraint_name().unwrap(),
            "lookup_floating_ip_by_name_and_project",
        );

        // But the same name in a different project is fine.
        let eip = ExternalIp {
            id: Uuid::new_v4(),
            ip: "10.0.0.2".parse().unwrap(),
            project_id: Some(ProjectUuid::new_v4().into()),
            ..eip
        };
        let result = diesel::insert_into(dsl::external_ip)
            .values(eip.clone())
            .execute_async(&*conn)
            .await;
        let Ok(_) = &result else {
            panic!(
                "Expected to be able to insert an instance Floating IP \
                with the same name as another but in a different project. \n\
                \nrow: {eip:#?}\nresult: {result:#?}",
            );
        };

        db.terminate().await;
        logctx.cleanup_successful();
    }
}
