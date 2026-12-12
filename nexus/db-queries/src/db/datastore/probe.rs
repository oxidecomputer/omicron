// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::net::IpAddr;

use crate::authz;
use crate::authz::ApiResource;
use crate::context::OpContext;
use crate::db;
use crate::db::datastore::DataStoreConnection;
use crate::db::datastore::SQL_BATCH_SIZE;
use crate::db::datastore::multicast::ops::member_attach::AttachMemberError;
use crate::db::datastore::multicast::ops::member_attach::AttachMemberToGroupStatement;
use crate::db::model::DbTypedUuid;
use crate::db::model::Name;
use crate::db::model::to_db_typed_uuid;
use crate::db::pagination::Paginator;
use crate::db::pagination::paginated;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::Utc;
use diesel::JoinOnDsl as _;
use diesel::NullableExpressionMethods as _;
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use iddqd::IdHashMap;
use ipnetwork::IpNetwork;
use nexus_db_errors::ErrorHandler;
use nexus_db_errors::OptionalError;
use nexus_db_errors::TransactionError;
use nexus_db_errors::public_error_from_diesel;
use nexus_db_errors::retryable;
use nexus_db_lookup::LookupPath;
use nexus_db_model::ExternalIp;
use nexus_db_model::IncompleteExternalIp;
use nexus_db_model::IncompleteNetworkInterface;
use nexus_db_model::IpAttachState;
use nexus_db_model::IpPoolType;
use nexus_db_model::IpVersion;
use nexus_db_model::MemberParentRef;
use nexus_db_model::MulticastGroupMemberParentKind;
use nexus_db_model::MulticastGroupMemberState;
use nexus_db_model::NatEntryValues;
use nexus_db_model::NetworkInterfaceKind;
use nexus_db_model::Probe;
use nexus_db_model::VpcSubnet;
use nexus_types::external_api::instance::PrivateIpStackCreate;
use nexus_types::external_api::probe::ProbeInfo;
use nexus_types::identity::Resource;
use omicron_common::api::external::CreateResult;
use omicron_common::api::external::DataPageParams;
use omicron_common::api::external::DeleteResult;
use omicron_common::api::external::Error;
use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::external::ListResultVec;
use omicron_common::api::external::LookupResult;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::NameOrId;
use omicron_common::api::external::ResourceType;
use omicron_common::api::external::http_pagination::PaginatedBy;
use omicron_uuid_kinds::GenericUuid as _;
use omicron_uuid_kinds::MulticastGroupUuid;
use omicron_uuid_kinds::ProbeKind;
use omicron_uuid_kinds::ProbeUuid;
use omicron_uuid_kinds::SledUuid;
use ref_cast::RefCast;
use sled_agent_types::inventory::NetworkInterface;
use sled_agent_types::probes::ProbeCreate;
use slog_error_chain::InlineErrorChain;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeMulticastMembership {
    pub group_id: MulticastGroupUuid,
    pub source_ips: Vec<IpAddr>,
}

impl super::DataStore {
    /// List the probes for the given project.
    pub async fn probe_list(
        &self,
        opctx: &OpContext,
        authz_project: &authz::Project,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<ProbeInfo> {
        opctx.authorize(authz::Action::ListChildren, authz_project).await?;

        use nexus_db_schema::schema::probe::dsl;
        use nexus_db_schema::schema::vpc_subnet::dsl as vpc_subnet_dsl;

        let conn = self.pool_connection_authorized(opctx).await?;

        let probes = match pagparams {
            PaginatedBy::Id(pagparams) => {
                paginated(dsl::probe, dsl::id, &pagparams)
            }
            PaginatedBy::Name(pagparams) => paginated(
                dsl::probe,
                dsl::name,
                &pagparams.map_name(|n| Name::ref_cast(n)),
            ),
        }
        .filter(dsl::project_id.eq(to_db_typed_uuid(authz_project.id())))
        .filter(dsl::time_deleted.is_null())
        .select(Probe::as_select())
        .load_async(&*conn)
        .await
        .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        let mut result = Vec::with_capacity(probes.len());

        for probe in probes.into_iter() {
            let external_ips = self
                .probe_lookup_external_ips(opctx, probe.id())
                .await?
                .into_iter()
                .map(Into::into)
                .collect();

            let interface =
                self.probe_get_network_interface(opctx, probe.id()).await?;

            let vni = self.resolve_vpc_to_vni(opctx, interface.vpc_id).await?;

            let db_subnet = vpc_subnet_dsl::vpc_subnet
                .filter(vpc_subnet_dsl::id.eq(interface.subnet_id))
                .select(VpcSubnet::as_select())
                .first_async(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(e, ErrorHandler::Server)
                })?;

            let interface = NetworkInterface {
                vni: vni.0,
                ..interface.into_internal(
                    db_subnet.ipv4_block.0,
                    db_subnet.ipv6_block.0,
                )?
            };

            result.push(ProbeInfo {
                id: probe.id().into_untyped_uuid(),
                name: probe.name().clone(),
                sled: probe.sled(),
                interface,
                external_ips,
            })
        }

        Ok(result)
    }

    async fn resolve_probe_info(
        &self,
        opctx: &OpContext,
        probe: &Probe,
        conn: &DataStoreConnection,
    ) -> LookupResult<ProbeInfo> {
        use nexus_db_schema::schema::vpc_subnet::dsl as vpc_subnet_dsl;

        let external_ips = self
            .probe_lookup_external_ips(opctx, probe.id())
            .await?
            .into_iter()
            .map(Into::into)
            .collect();

        let interface =
            self.probe_get_network_interface(opctx, probe.id()).await?;

        let db_subnet = vpc_subnet_dsl::vpc_subnet
            .filter(vpc_subnet_dsl::id.eq(interface.subnet_id))
            .select(VpcSubnet::as_select())
            .first_async(&**conn)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))?;

        let vni = self.resolve_vpc_to_vni(opctx, interface.vpc_id).await?;

        let interface = NetworkInterface {
            vni: vni.0,
            ..interface
                .into_internal(db_subnet.ipv4_block.0, db_subnet.ipv6_block.0)?
        };

        Ok(ProbeInfo {
            id: probe.id().into_untyped_uuid(),
            name: probe.name().clone(),
            sled: probe.sled(),
            interface,
            external_ips,
        })
    }

    /// Get information about a particular probe given its name or id.
    pub async fn probe_get(
        &self,
        opctx: &OpContext,
        authz_project: &authz::Project,
        name_or_id: &NameOrId,
    ) -> LookupResult<ProbeInfo> {
        let probe = self.probe_fetch(opctx, authz_project, name_or_id).await?;
        let conn = self.pool_connection_authorized(opctx).await?;
        self.resolve_probe_info(opctx, &probe, &conn).await
    }

    pub async fn probe_fetch(
        &self,
        opctx: &OpContext,
        authz_project: &authz::Project,
        name_or_id: &NameOrId,
    ) -> LookupResult<Probe> {
        use nexus_db_schema::schema::probe;
        use nexus_db_schema::schema::probe::dsl;
        opctx.authorize(authz::Action::CreateChild, authz_project).await?;
        let conn = self.pool_connection_authorized(opctx).await?;

        let name_or_id = name_or_id.clone();

        match name_or_id {
            NameOrId::Name(name) => dsl::probe
                .filter(probe::name.eq(name.to_string()))
                .filter(probe::time_deleted.is_null())
                .filter(
                    probe::project_id.eq(to_db_typed_uuid(authz_project.id())),
                )
                .select(Probe::as_select())
                .limit(1)
                .first_async::<Probe>(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(
                        e,
                        ErrorHandler::NotFoundByLookup(
                            ResourceType::Probe,
                            LookupType::ByName(name.to_string()),
                        ),
                    )
                }),
            NameOrId::Id(id) => dsl::probe
                .filter(probe::id.eq(id))
                .filter(probe::time_deleted.is_null())
                .filter(
                    probe::project_id.eq(to_db_typed_uuid(authz_project.id())),
                )
                .select(Probe::as_select())
                .limit(1)
                .first_async::<Probe>(&*conn)
                .await
                .map_err(|e| {
                    public_error_from_diesel(
                        e,
                        ErrorHandler::NotFoundByLookup(
                            ResourceType::Probe,
                            LookupType::ById(id),
                        ),
                    )
                }),
        }
    }

    /// Add a probe to the data store.
    pub async fn probe_create(
        &self,
        opctx: &OpContext,
        authz_project: &authz::Project,
        probe: &Probe,
        ip_pool: Option<authz::IpPool>,
        ip_version: Option<IpVersion>,
        multicast_memberships: &[ProbeMulticastMembership],
    ) -> CreateResult<Probe> {
        use nexus_db_schema::schema::nat_entry;
        use nexus_db_schema::schema::probe::dsl;
        use nexus_db_schema::schema::{sled, vpc};

        opctx.authorize(authz::Action::CreateChild, authz_project).await?;

        let (authz_pool, _) = self
            .resolve_pool_for_allocation(
                opctx,
                ip_pool,
                IpPoolType::Unicast,
                ip_version,
            )
            .await?;
        let silo_id = opctx.authn.silo_required()?.id();
        let pool_lookup = authz_pool.lookup_type().clone();
        let external_ip = IncompleteExternalIp::for_ephemeral_probe(
            Uuid::new_v4(),
            probe.id(),
            authz_pool.id(),
            silo_id,
        );

        let default_name = omicron_common::api::external::Name::try_from(
            "default".to_string(),
        )
        .unwrap();
        let internal_default_name = db::model::Name::from(default_name.clone());

        let (.., db_subnet) = LookupPath::new(opctx, self)
            .project_id(authz_project.id())
            .vpc_name(&internal_default_name)
            .vpc_subnet_name(&internal_default_name)
            .fetch()
            .await?;

        let incomplete = IncompleteNetworkInterface::new_probe(
            Uuid::new_v4(),
            probe.id(),
            db_subnet,
            IdentityMetadataCreateParams {
                name: probe.name().clone(),
                description: format!(
                    "default primary interface for {}",
                    probe.name(),
                ),
            },
            PrivateIpStackCreate::auto_dual_stack(),
            None, //Request MAC address assignment
        )?;

        let memberships: Vec<(MulticastGroupUuid, Vec<IpNetwork>)> =
            multicast_memberships
                .iter()
                .map(|membership| {
                    let sources = membership
                        .source_ips
                        .iter()
                        .copied()
                        .map(IpNetwork::from)
                        .collect();
                    (membership.group_id, sources)
                })
                .collect();

        let conn = self.pool_connection_authorized(opctx).await?;
        let err = OptionalError::new();
        self.transaction_retry_wrapper("probe_create")
            .transaction(&conn, |conn| {
                let err = err.clone();
                let external_ip = external_ip.clone();
                let pool_lookup = pool_lookup.clone();
                let incomplete = incomplete.clone();
                let probe = probe.clone();
                let memberships = memberships.clone();
                async move {
                    let ip = Self::allocate_external_ip_on_connection(
                        &conn,
                        external_ip,
                        pool_lookup,
                    )
                    .await
                    .map_err(|e| e.into_diesel(&err))?;

                    let nic = self
                        .create_network_interface_raw_conn(&conn, incomplete)
                        .await
                        .map_err(|e| {
                            e.map(|e| e.into_external()).into_diesel(&err)
                        })?;

                    let name = probe.name().to_string();
                    let probe = diesel::insert_into(dsl::probe)
                        .values(probe)
                        .returning(Probe::as_returning())
                        .get_result_async(&conn)
                        .await
                        .map_err(|e| {
                            if retryable(&e) {
                                return e;
                            }
                            err.bail(TransactionError::CustomError(
                                public_error_from_diesel(
                                    e,
                                    ErrorHandler::Conflict(
                                        ResourceType::Probe,
                                        &name,
                                    ),
                                ),
                            ))
                        })?;

                    let parent = MemberParentRef::Probe(probe.id());
                    for (group_id, sources) in memberships {
                        AttachMemberToGroupStatement::new(
                            group_id,
                            parent,
                            Uuid::new_v4(),
                            Some(sources),
                        )
                        .execute(&conn)
                        .await
                        .map_err(|e| match e {
                            AttachMemberError::DatabaseError(e)
                                if retryable(&e) =>
                            {
                                e
                            }
                            e => err
                                .bail(TransactionError::CustomError(e.into())),
                        })?;
                    }

                    // If the probe is deleted before we insert its NAT entry,
                    // another probe may already have the address. Insert the
                    // entry in the same transaction as the allocation.
                    //
                    // The insert draws `version_added` from the `nat_version`
                    // sequence, which does not wait for commit. Dendrite reads
                    // NAT changes above the highest version it has seen, so
                    // the insert goes last to keep the gap between drawing
                    // the version and committing as short as possible.
                    let sled_address = sled::table
                        .filter(sled::id.eq(probe.sled))
                        .filter(sled::time_deleted.is_null())
                        .select(sled::ip)
                        .first_async(&conn)
                        .await
                        .map_err(|e| {
                            if retryable(&e) {
                                return e;
                            }
                            err.bail(TransactionError::CustomError(
                                public_error_from_diesel(
                                    e,
                                    ErrorHandler::NotFoundByLookup(
                                        ResourceType::Sled,
                                        LookupType::by_id(probe.sled()),
                                    ),
                                ),
                            ))
                        })?;
                    let vni = vpc::table
                        .filter(vpc::id.eq(nic.vpc_id))
                        .filter(vpc::time_deleted.is_null())
                        .select(vpc::vni)
                        .first_async(&conn)
                        .await?;
                    diesel::insert_into(nat_entry::table)
                        .values(NatEntryValues {
                            external_address: ip.ip.into(),
                            first_port: ip.first_port,
                            last_port: ip.last_port,
                            sled_address,
                            vni,
                            mac: nic.mac,
                        })
                        .execute_async(&conn)
                        .await?;

                    Ok(probe)
                }
            })
            .await
            .map_err(|e| {
                err.take()
                    .unwrap_or(TransactionError::Database(e))
                    .into_public_ignore_retries()
            })
    }

    /// List the ID and create-time parameters for probes on a seld.
    ///
    /// The probe-create API in the sled-agent requires data built from a number
    /// of tables (probes, network interfaces, vpcs, etc). This method queries
    /// all of them (in batches) and constructs the creation parameters. It
    /// makes enough queries to get all records, so should be used in
    /// latency-insensitive contexts like background tasks.
    pub async fn list_all_probe_create_params_for_sled_batched(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
    ) -> Result<IdHashMap<ProbeCreate>, Error> {
        opctx.check_complex_operations_allowed()?;
        opctx.authorize(authz::Action::ListChildren, &authz::FLEET).await?;
        let mut paginator = Paginator::new(
            SQL_BATCH_SIZE,
            dropshot::PaginationOrder::Ascending,
        );
        let mut all_probes_for_sled = IdHashMap::new();
        while let Some(p) = paginator.next() {
            let batch = self
                .list_probe_create_params_for_sled(
                    opctx,
                    sled_id,
                    &p.current_pagparams(),
                )
                .await?;
            paginator =
                p.found_batch(&batch, &|probe| probe.id.into_untyped_uuid());
            for probe in batch {
                all_probes_for_sled.insert_unique(probe).map_err(|err| {
                    Error::internal_error(format!(
                        "encountered multiple probe create parameters for \
                         sled {sled_id} with the same probe ID {} (does a \
                         probe have more than one external IP or NIC?): {}",
                        err.new_item().id,
                        InlineErrorChain::new(&err),
                    ))
                })?;
            }
        }
        Ok(all_probes_for_sled)
    }

    // Construct a page of probe-create parameters for a specific sled.
    async fn list_probe_create_params_for_sled(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
        pagparams: &DataPageParams<'_, Uuid>,
    ) -> ListResultVec<ProbeCreate> {
        use nexus_db_schema::schema::{
            external_ip, network_interface, probe, vpc, vpc_subnet,
        };

        // TODO-correctness: This inner join below assumes exactly one external
        // IP for each probe. That's true today because of how we specify the
        // create-params in the external API. That has one IP Pool, and we
        // create exactly one external IP for the probe from that pool. If we
        // allow multiple IPs, then we'll need to change this to add group the
        // external IPs by the probe ID.
        //
        // In that case, we'd get rows like:
        //
        // probe_id, vpc stuff, vpc_subnet stuff, [eip0, eip1, ...]
        paginated(probe::dsl::probe, probe::dsl::id, pagparams)
            .inner_join(
                external_ip::dsl::external_ip
                    .on(external_ip::dsl::parent_id
                        .eq(probe::dsl::id.nullable())),
            )
            .inner_join(
                network_interface::dsl::network_interface
                    .on(network_interface::dsl::parent_id.eq(probe::dsl::id)),
            )
            .inner_join(
                vpc_subnet::dsl::vpc_subnet
                    .on(vpc_subnet::dsl::id
                        .eq(network_interface::dsl::subnet_id)),
            )
            .inner_join(
                vpc::dsl::vpc.on(vpc::dsl::id.eq(vpc_subnet::dsl::vpc_id)),
            )
            .filter(probe::dsl::sled.eq(to_db_typed_uuid(sled_id)))
            .filter(probe::dsl::time_deleted.is_null())
            .filter(external_ip::dsl::is_probe.eq(true))
            .filter(external_ip::dsl::time_deleted.is_null())
            .filter(
                network_interface::dsl::kind.eq(NetworkInterfaceKind::Probe),
            )
            .filter(network_interface::dsl::time_deleted.is_null())
            .filter(vpc_subnet::dsl::time_deleted.is_null())
            .filter(vpc::dsl::time_deleted.is_null())
            .select((
                probe::dsl::id,
                external_ip::dsl::ip,
                external_ip::dsl::first_port,
                external_ip::dsl::last_port,
                external_ip::dsl::kind,
                nexus_db_model::NetworkInterface::as_select(),
                vpc_subnet::dsl::ipv4_block,
                vpc_subnet::dsl::ipv6_block,
                vpc::dsl::vni,
            ))
            .get_results_async::<(
                DbTypedUuid<ProbeKind>,
                ipnetwork::IpNetwork,
                nexus_db_model::SqlU16,
                nexus_db_model::SqlU16,
                nexus_db_model::IpKind,
                nexus_db_model::NetworkInterface,
                nexus_db_model::Ipv4Net,
                nexus_db_model::Ipv6Net,
                nexus_db_model::Vni,
            )>(&*self.pool_connection_authorized(opctx).await?)
            .await
            .map_err(|e| public_error_from_diesel(e, ErrorHandler::Server))
            .and_then(|rows| {
                rows.into_iter()
                    .map(
                        |(
                            probe_id,
                            ip,
                            first_port,
                            last_port,
                            kind,
                            nic,
                            ipv4_block,
                            ipv6_block,
                            vni,
                        )| {
                            let kind = db_ip_kind_to_sled(kind);
                            let external_ips =
                                vec![sled_agent_types::probes::ExternalIp {
                                    first_port: first_port.into(),
                                    ip: ip.ip(),
                                    kind,
                                    last_port: last_port.into(),
                                }];
                            let interface = NetworkInterface {
                                vni: vni.0,
                                ..nic.into_internal(*ipv4_block, *ipv6_block)?
                            };
                            Ok(ProbeCreate {
                                id: probe_id.into(),
                                external_ips,
                                interface,
                            })
                        },
                    )
                    .collect::<Result<_, _>>()
            })
    }

    /// Remove a probe from the data store.
    pub async fn probe_delete(
        &self,
        opctx: &OpContext,
        authz_project: &authz::Project,
        probe_id: ProbeUuid,
    ) -> DeleteResult {
        use nexus_db_schema::schema::external_ip;
        use nexus_db_schema::schema::multicast_group_member;
        use nexus_db_schema::schema::network_interface;
        use nexus_db_schema::schema::probe::dsl;

        opctx.authorize(authz::Action::CreateChild, authz_project).await?;

        let project_id = to_db_typed_uuid(authz_project.id());
        let id = probe_id.into_untyped_uuid();

        let conn = self.pool_connection_authorized(opctx).await?;
        self.transaction_retry_wrapper("probe_delete")
            .transaction(&conn, |conn| async move {
                let now = Utc::now();
                let deleted = diesel::update(dsl::probe)
                    .filter(dsl::id.eq(to_db_typed_uuid(probe_id)))
                    .filter(dsl::project_id.eq(project_id))
                    .filter(dsl::time_deleted.is_null())
                    .set(dsl::time_deleted.eq(now))
                    .execute_async(&conn)
                    .await?;
                if deleted == 0 {
                    return Err(diesel::result::Error::NotFound);
                }

                let external_ips: Vec<ExternalIp> = external_ip::table
                    .filter(external_ip::time_deleted.is_null())
                    .filter(external_ip::is_probe.eq(true))
                    .filter(external_ip::parent_id.eq(id))
                    .select(ExternalIp::as_select())
                    .load_async(&conn)
                    .await?;

                diesel::update(external_ip::table)
                    .filter(external_ip::time_deleted.is_null())
                    .filter(external_ip::is_probe.eq(true))
                    .filter(external_ip::parent_id.eq(id))
                    .set((
                        external_ip::time_deleted.eq(now),
                        external_ip::state.eq(IpAttachState::Detached),
                    ))
                    .execute_async(&conn)
                    .await?;

                diesel::update(network_interface::table)
                    .filter(network_interface::time_deleted.is_null())
                    .filter(
                        network_interface::kind.eq(NetworkInterfaceKind::Probe),
                    )
                    .filter(network_interface::parent_id.eq(id))
                    .set(network_interface::time_deleted.eq(now))
                    .execute_async(&conn)
                    .await?;

                diesel::update(multicast_group_member::table)
                    .filter(multicast_group_member::time_deleted.is_null())
                    .filter(
                        multicast_group_member::parent_kind
                            .eq(MulticastGroupMemberParentKind::Probe),
                    )
                    .filter(multicast_group_member::parent_id.eq(id))
                    .set((
                        multicast_group_member::state
                            .eq(MulticastGroupMemberState::Left),
                        multicast_group_member::time_deleted.eq(now),
                        multicast_group_member::time_modified.eq(now),
                    ))
                    .execute_async(&conn)
                    .await?;

                // The NAT update pulls `version_removed` from `nat_version`.
                // As in `probe_create`, we run these updates last to shorten
                // the interval between assigning the version and committing.
                for external_ip in &external_ips {
                    Self::nat_delete_by_external_ip_on_conn(&conn, external_ip)
                        .await?;
                }

                Ok(())
            })
            .await
            .map_err(|e| {
                public_error_from_diesel(
                    e,
                    ErrorHandler::NotFoundByLookup(
                        ResourceType::Probe,
                        LookupType::by_id(probe_id),
                    ),
                )
            })
    }
}

const fn db_ip_kind_to_sled(
    kind: nexus_db_model::IpKind,
) -> sled_agent_types::probes::IpKind {
    match kind {
        nexus_db_model::IpKind::SNat => sled_agent_types::probes::IpKind::Snat,
        nexus_db_model::IpKind::Ephemeral => {
            sled_agent_types::probes::IpKind::Ephemeral
        }
        nexus_db_model::IpKind::Floating => {
            sled_agent_types::probes::IpKind::Floating
        }
    }
}
