// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Multicast group management.
//!
//! See [RFD 488](https://rfd.shared.oxide.computer/rfd/488) for the bifurcated design.
//!
//! # Scoping
//!
//! Multicast groups are fleet-scoped for visibility: any authenticated user can
//! list and read groups, and instances from different projects or silos can
//! join the same group.
//!
//! # Access control
//!
//! Fleet administrators control multicast access by creating multicast IP pools
//! and linking them to silos. A silo can only use multicast pools that are
//! linked to it. Cross-silo multicast is enabled by linking the same pool to
//! multiple silos. This is the same model used for unicast IP pools.
//!
//! # Lifecycle
//!
//! Groups are created implicitly when the first member joins (via member-add)
//! and deleted when the last member leaves. The group's IP is allocated from
//! the multicast pool on creation and returned on deletion.
//!
//! Groups use their UUID as the dpd tag for switch configuration. This avoids
//! races when group names are reused after deletion.
//!
//! # Authorization
//!
//! - list/read groups: any authenticated user
//! - add/remove members: requires read on the group and modify on the instance
//!
//! # VNI
//!
//! All multicast groups use `DEFAULT_MULTICAST_VNI` (77), which is reserved for
//! multicast and below the guest VNI range.
//!
//! # Underlay Prefix
//!
//! Underlay multicast addresses live within the fixed admin-local (scoped)
//! prefix [`UNDERLAY_MULTICAST_SUBNET`] (ff04::/64). External addresses are
//! mapped deterministically into this /64 and persisted with a per-group salt
//! for collision avoidance.
//!
//! [`UNDERLAY_MULTICAST_SUBNET`]: dpd_types::mcast::UNDERLAY_MULTICAST_SUBNET

use std::net::IpAddr;
use std::sync::Arc;

use dpd_types::mcast;
use ref_cast::RefCast;
use slog::{debug, error};
use slog_error_chain::InlineErrorChain;

use super::MAX_MULTICAST_GROUPS_PER_INSTANCE;
use nexus_db_lookup::{LookupPath, lookup};
use nexus_db_model::{Name, StoredMulticastIpError};
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::datastore::multicast::{
    ExternalMulticastGroupWithSources, MulticastGroupAllocationParams,
    MulticastIpAllocation,
};
use nexus_db_queries::{authz, db};
use nexus_types::external_api::multicast;
use omicron_common::api::external::{
    self, CreateResult, DataPageParams, DeleteResult,
    IdentityMetadataCreateParams, ListResultVec, LookupResult,
    http_pagination::PaginatedBy,
};
use omicron_uuid_kinds::{GenericUuid, InstanceUuid, MulticastGroupUuid};

pub(crate) mod dataplane;

impl super::Nexus {
    /// Look up a fleet-scoped multicast group by name, ID, or IP address.
    ///
    /// Returns a lookup builder for authorization and fetching. For IP lookups,
    /// the group is fetched first to resolve the ID, then a builder is created.
    pub(crate) async fn multicast_group_lookup<'a>(
        &'a self,
        opctx: &'a OpContext,
        multicast_group_selector: &'a multicast::MulticastGroupSelector,
    ) -> LookupResult<lookup::MulticastGroup<'a>> {
        // Multicast groups are fleet-scoped (like IP pools)
        match &multicast_group_selector.multicast_group {
            multicast::MulticastGroupIdentifier::Id(id) => {
                let multicast_group =
                    LookupPath::new(opctx, &self.db_datastore)
                        .multicast_group_id(*id);
                Ok(multicast_group)
            }
            multicast::MulticastGroupIdentifier::Name(name) => {
                let multicast_group =
                    LookupPath::new(opctx, &self.db_datastore)
                        .multicast_group_name(Name::ref_cast(name));
                Ok(multicast_group)
            }
            multicast::MulticastGroupIdentifier::Ip(ip) => {
                // IP lookup requires fetching first to resolve the ID
                let group = self
                    .db_datastore
                    .multicast_group_lookup_by_ip(opctx, ip.ip())
                    .await?;
                let multicast_group =
                    LookupPath::new(opctx, &self.db_datastore)
                        .multicast_group_id(group.identity.id);
                Ok(multicast_group)
            }
        }
    }

    /// Create a multicast group (called during implicit creation from join).
    ///
    /// Access control is enforced by pool linking: the IP is allocated from a
    /// multicast pool linked to the caller's silo.
    ///
    /// Note: SSM validation is done at member join time, not group creation.
    /// Groups don't store sources directly; sources are per-member. The group's
    /// `source_ips` view field shows the union of all active member sources.
    pub(crate) async fn multicast_group_create(
        &self,
        opctx: &OpContext,
        params: &MulticastGroupAllocationParams,
    ) -> CreateResult<(
        db::model::ExternalMulticastGroup,
        mcast::ExternalMulticastIp,
    )> {
        // Create multicast group (fleet-scoped, uses DEFAULT_MULTICAST_VNI)
        // Pool resolution (from explicit IP or default) happens in datastore.
        let allocated = self
            .db_datastore
            .allocate_external_multicast_group(opctx, params)
            .await?;

        // Activate reconciler to process the new group ("Creating" → "Active")
        self.background_tasks.task_multicast_reconciler.activate();
        Ok(allocated)
    }

    /// View a multicast group by selector.
    ///
    /// Returns the full API view with `source_ips` populated as the union of
    /// all member source IPs.
    ///
    /// For IP lookups, this avoids a double-fetch by fetching once to get the
    /// group, building the authz object, and authorizing.
    ///
    /// For Name/ID lookups, this uses the standard lookup + fetch path.
    pub(crate) async fn multicast_group_view(
        &self,
        opctx: &OpContext,
        selector: &multicast::MulticastGroupSelector,
    ) -> Result<multicast::MulticastGroup, external::Error> {
        let group = match &selector.multicast_group {
            multicast::MulticastGroupIdentifier::Ip(ip) => {
                // IP lookup -> fetch once and authorize
                let group = self
                    .db_datastore
                    .multicast_group_lookup_by_ip(opctx, ip.ip())
                    .await?;
                let authz_group = authz::MulticastGroup::new(
                    authz::FLEET,
                    group.identity.id,
                    external::LookupType::ById(group.identity.id),
                );
                opctx.authorize(authz::Action::Read, &authz_group).await?;
                group
            }
            _ => {
                // Name/ID lookup -> use lookup builder + fetch
                let group_lookup =
                    self.multicast_group_lookup(opctx, selector).await?;
                let (.., authz_group) =
                    group_lookup.lookup_for(authz::Action::Read).await?;
                self.db_datastore
                    .multicast_group_fetch(
                        opctx,
                        MulticastGroupUuid::from_untyped_uuid(authz_group.id()),
                    )
                    .await?
            }
        };

        // Build the full view with source_ips (possibly) populated
        self.multicast_group_to_view(opctx, group).await
    }

    /// Convert a DB model to API view with source IPs (unioned over members) populated.
    async fn multicast_group_to_view(
        &self,
        opctx: &OpContext,
        group: db::model::ExternalMulticastGroup,
    ) -> Result<multicast::MulticastGroup, external::Error> {
        let group_id = MulticastGroupUuid::from_untyped_uuid(group.identity.id);

        let filter_state_map = self
            .db_datastore
            .multicast_groups_source_filter_state(opctx, &[group_id])
            .await?;
        let (source_ips, has_any_source_member) = filter_state_map
            .get(&group.identity.id)
            .map(|state| {
                (
                    state.specific_sources.iter().copied().collect(),
                    state.has_any_source_member,
                )
            })
            .unwrap_or_default();

        Ok(ExternalMulticastGroupWithSources {
            group,
            source_ips,
            has_any_source_member,
        }
        .into())
    }

    /// List all multicast groups with full view.
    pub(crate) async fn multicast_groups_list(
        &self,
        opctx: &OpContext,
        pagparams: &PaginatedBy<'_>,
    ) -> Result<Vec<multicast::MulticastGroup>, external::Error> {
        opctx
            .authorize(
                authz::Action::ListChildren,
                &authz::MULTICAST_GROUP_LIST,
            )
            .await?;
        let groups =
            self.db_datastore.multicast_groups_list(opctx, pagparams).await?;

        // Batch-fetch source_ips for all groups
        let group_ids: Vec<MulticastGroupUuid> = groups
            .iter()
            .map(|g| MulticastGroupUuid::from_untyped_uuid(g.identity.id))
            .collect();
        let filter_state_map = self
            .db_datastore
            .multicast_groups_source_filter_state(opctx, &group_ids)
            .await?;

        groups
            .into_iter()
            .map(|group| {
                let (source_ips, has_any_source_member) = filter_state_map
                    .get(&group.identity.id)
                    .map(|state| {
                        (
                            state.specific_sources.iter().copied().collect(),
                            state.has_any_source_member,
                        )
                    })
                    .unwrap_or_default();
                Ok(ExternalMulticastGroupWithSources {
                    group,
                    source_ips,
                    has_any_source_member,
                }
                .into())
            })
            .collect()
    }

    /// Join an instance to a multicast group by identifier (IP, name, or ID).
    ///
    /// # Authorization
    ///
    /// Requires `Modify` on the instance. Groups are fleet-scoped resources
    /// readable by any authenticated user; authorization is enforced on the
    /// instance being attached.
    ///
    /// # Behavior
    ///
    /// - **IP/name joins**: Creates the group implicitly if it doesn't exist
    /// - **ID joins**: The group must already exist (returns error otherwise)
    /// - **Source IPs**: Optional for ASM, but required for SSM addresses
    ///   ([`mcast::is_ssm_address`])
    /// - **IP version**: Required when joining by name if multiple default
    ///   pools exist
    /// - **Probe parent**: Returns an internal error if the attachment query
    ///   yields a probe member.
    pub(crate) async fn instance_join_multicast_group(
        self: &Arc<Self>,
        opctx: &OpContext,
        group_identifier: &multicast::MulticastGroupIdentifier,
        instance_lookup: &lookup::Instance<'_>,
        source_ips: Option<&[IpAddr]>,
        ip_version: Option<external::IpVersion>,
    ) -> CreateResult<multicast::InstanceMulticastMember> {
        // Check if multicast is enabled
        if !self.multicast_enabled() {
            return Err(external::Error::invalid_request(
                "multicast functionality is currently disabled",
            ));
        }

        let sources = exact_sources(source_ips)?;

        // Authorize instance modification upfront
        let (.., authz_instance) =
            instance_lookup.lookup_for(authz::Action::Modify).await?;
        let instance_id = InstanceUuid::from_untyped_uuid(authz_instance.id());

        // Multicast joins during instance create are limited to at most
        // MAX_MULTICAST_GROUPS_PER_INSTANCE entries, primarily to bound saga
        // length. We impose the same limit here for consistency, but may want
        // to revisit doing so depending on customer need.
        let current_members = self
            .db_datastore
            .multicast_group_members_list_by_instance(
                opctx,
                instance_id,
                &DataPageParams::max_page(),
            )
            .await?;

        if current_members.len() >= MAX_MULTICAST_GROUPS_PER_INSTANCE {
            return Err(external::Error::invalid_request(&format!(
                "An instance may not join more than {} multicast groups",
                MAX_MULTICAST_GROUPS_PER_INSTANCE,
            )));
        }

        // Find or create the group based on identifier type.
        // SSM validation happens inside resolve functions.
        let join = self
            .resolve_multicast_group_identifier_with_sources(
                opctx,
                &MulticastJoinParams {
                    group: group_identifier.clone(),
                    sources,
                    ip_version,
                },
            )
            .await?;

        // Attach the member with its source IPs
        let member = self
            .db_datastore
            .multicast_group_member_attach_to_instance(
                opctx,
                join.group_id(),
                instance_id,
                join.source_ips().as_deref(),
            )
            .await?;

        // Activate reconciler to process the new member
        self.background_tasks.task_multicast_reconciler.activate();
        instance_multicast_member(member)
    }

    /// Resolve group by IP, either by finding an existing group or creating a
    /// new one.
    ///
    /// Source IPs are per-member, not per-group. Each member can subscribe to
    /// different sources.
    ///
    /// Validates source IPs (address family match, SSM requirements) upfront.
    async fn resolve_or_create_group_by_ip(
        &self,
        opctx: &OpContext,
        group_ip: mcast::ExternalMulticastIp,
        sources: Option<&[mcast::ExactSource]>,
    ) -> Result<MulticastJoin, external::Error> {
        let ip = group_ip.ip();
        // SSM groups always require sources when joining
        let sources = check_sources(group_ip, sources)?;

        // Try to find existing group by IP
        match self.db_datastore.multicast_group_lookup_by_ip(opctx, ip).await {
            Ok(existing) => {
                // Authorize Read for audit trail symmetry with name/ID paths
                let authz_group = authz::MulticastGroup::new(
                    authz::FLEET,
                    existing.identity.id,
                    external::LookupType::ById(existing.identity.id),
                );
                opctx.authorize(authz::Action::Read, &authz_group).await?;
                return Ok(MulticastJoin {
                    group_id: MulticastGroupUuid::from_untyped_uuid(
                        existing.identity.id,
                    ),
                    sources,
                });
            }
            Err(external::Error::ObjectNotFound { .. }) => {
                // Fall through to creation
            }
            Err(e) => return Err(e),
        }

        let create_params = MulticastGroupAllocationParams {
            identity: IdentityMetadataCreateParams {
                name: generate_group_name_from_ip(ip)?,
                description: format!(
                    "Implicitly created multicast group for {ip}"
                ),
            },
            ip_allocation: MulticastIpAllocation::Explicit { ip: group_ip },
        };

        // Create the group; on conflict -> re-lookup
        match self.multicast_group_create(opctx, &create_params).await {
            Ok((created, _)) => Ok(MulticastJoin {
                group_id: MulticastGroupUuid::from_untyped_uuid(
                    created.identity.id,
                ),
                sources,
            }),
            Err(external::Error::ObjectAlreadyExists { .. }) => {
                // Another request created it first -> re-lookup
                let group = self
                    .db_datastore
                    .multicast_group_lookup_by_ip(opctx, ip)
                    .await?;
                // Authorize Read for audit trail symmetry
                let authz_group = authz::MulticastGroup::new(
                    authz::FLEET,
                    group.identity.id,
                    external::LookupType::ById(group.identity.id),
                );
                opctx.authorize(authz::Action::Read, &authz_group).await?;
                Ok(MulticastJoin {
                    group_id: MulticastGroupUuid::from_untyped_uuid(
                        group.identity.id,
                    ),
                    sources,
                })
            }
            Err(e) => Err(e),
        }
    }

    /// Resolve group by name, either find an existing one or create a new group.
    ///
    /// Source IPs are per-member, not per-group. This function only
    /// resolves the group identity and sources are stored with the member.
    /// The `sources` parameter is used to determine pool selection preference
    /// (SSM vs ASM) when creating a new group.
    ///
    /// # Validation
    ///
    /// - Existing group: validates immediately (address family + SSM).
    ///   `ip_version` is ignored because the group's address sets the family.
    /// - New group: validates after pool allocation. Pool selection and
    ///   allocation are separate queries, and an operator can change the
    ///   pool's ranges in-between them. A source-free join can then receive an
    ///   SSM address. On a validation failure, the group is marked for
    ///   removal if it contains empty membership.
    ///   Note: a concurrent join may already have attached a member, causing
    ///   a failed marking to just log.
    async fn resolve_or_create_group_by_name(
        &self,
        opctx: &OpContext,
        name: Name,
        sources: Option<&[mcast::ExactSource]>,
        ip_version: Option<external::IpVersion>,
    ) -> Result<MulticastJoin, external::Error> {
        let selector = multicast::MulticastGroupSelector {
            multicast_group: multicast::MulticastGroupIdentifier::Name(
                name.clone().into(),
            ),
        };
        let group_lookup =
            self.multicast_group_lookup(opctx, &selector).await?;

        // Check if group exists; we use `fetch_for` to get multicast IP for validation
        match group_lookup.fetch_for(authz::Action::Read).await {
            Ok((.., db_group)) => {
                let group_ip = db_group
                    .dpd_multicast_ip()
                    .map_err(invalid_stored_address)?;
                return MulticastJoin::new(
                    db_group.identity.id,
                    group_ip,
                    sources,
                );
            }
            Err(external::Error::ObjectNotFound { .. }) => {
                // Fall through to create
            }
            Err(e) => return Err(e),
        }

        // All sources must share an IP family. We reject mixed sources
        // before pool selection asks for an `ip_version`.
        let source_version = match sources.and_then(|s| s.split_first()) {
            None => None,
            Some((first, rest)) => {
                let is_v4 = first.ip().is_ipv4();
                if let Some(other) =
                    rest.iter().find(|source| source.ip().is_ipv4() != is_v4)
                {
                    return Err(external::Error::invalid_request(format!(
                        "source IPs must be all IPv4 or all IPv6, but \
                             {} and {} differ",
                        first.ip(),
                        other.ip(),
                    )));
                }
                Some(if is_v4 {
                    external::IpVersion::V4
                } else {
                    external::IpVersion::V6
                })
            }
        };

        // `ip_version` only guides creation. If a concurrent join created the
        // group after the lookup above, the group's address selects instead.
        if let (Some(requested), Some(source_family)) =
            (ip_version, source_version)
            && requested != source_family
        {
            return match group_lookup.fetch_for(authz::Action::Read).await {
                Ok((.., db_group)) => {
                    let group_ip = db_group
                        .dpd_multicast_ip()
                        .map_err(invalid_stored_address)?;
                    MulticastJoin::new(db_group.identity.id, group_ip, sources)
                }
                Err(external::Error::ObjectNotFound { .. }) => {
                    Err(external::Error::invalid_request(format!(
                        "ip_version {requested} does not match the source \
                         IPs ({source_family})",
                    )))
                }
                Err(e) => Err(e),
            };
        }

        let create_params = MulticastGroupAllocationParams {
            identity: IdentityMetadataCreateParams {
                name: name.into(),
                description: "Implicitly created for instance attachment"
                    .to_string(),
            },
            ip_allocation: MulticastIpAllocation::Auto {
                ip_version: ip_version.or(source_version),
                has_sources: source_version.is_some(),
            },
        };

        // Create the group; on conflict -> re-lookup
        match self.multicast_group_create(opctx, &create_params).await {
            Ok((created, group_ip)) => {
                let group_id =
                    MulticastGroupUuid::from_untyped_uuid(created.identity.id);

                // The pool's ranges may have been modified since pool selection.
                // On failure, mark the group for removal unless a concurrent
                // join has already attached a member.
                match MulticastJoin::new(created.identity.id, group_ip, sources)
                {
                    Ok(join) => Ok(join),
                    Err(e) => {
                        if let Err(rollback_err) = self
                            .db_datastore
                            .mark_multicast_group_for_removal_if_no_members(
                                opctx, group_id,
                            )
                            .await
                        {
                            error!(
                                opctx.log,
                                "failed to mark orphaned multicast group for removal";
                                "group_id" => %group_id,
                                "allocated_ip" => %group_ip,
                                "error" => InlineErrorChain::new(&rollback_err),
                            );
                        }
                        Err(e)
                    }
                }
            }
            Err(
                create_err @ (external::Error::ObjectAlreadyExists { .. }
                | external::Error::InsufficientCapacity { .. }),
            ) => {
                // Another request created it first -> re-lookup
                let db_group =
                    match group_lookup.fetch_for(authz::Action::Read).await {
                        Ok((.., db_group)) => db_group,
                        Err(external::Error::ObjectNotFound { .. }) => {
                            return Err(create_err);
                        }
                        Err(e) => return Err(e),
                    };
                let group_ip = db_group
                    .dpd_multicast_ip()
                    .map_err(invalid_stored_address)?;
                MulticastJoin::new(db_group.identity.id, group_ip, sources)
            }
            Err(e) => Err(e),
        }
    }

    /// Resolve group by ID: must exist, no implicit creation.
    async fn resolve_group_by_id(
        &self,
        opctx: &OpContext,
        id: uuid::Uuid,
        sources: Option<&[mcast::ExactSource]>,
    ) -> Result<MulticastJoin, external::Error> {
        let selector = multicast::MulticastGroupSelector {
            multicast_group: multicast::MulticastGroupIdentifier::Id(id),
        };
        let group_lookup =
            self.multicast_group_lookup(opctx, &selector).await?;

        // Authorize and fetch -> group must exist
        let (.., db_group) =
            group_lookup.fetch_for(authz::Action::Read).await?;

        // Validate source IPs: address family + SSM requirements
        let group_ip =
            db_group.dpd_multicast_ip().map_err(invalid_stored_address)?;
        MulticastJoin::new(db_group.identity.id, group_ip, sources)
    }

    /// Resolve a multicast group identifier to a UUID (lookup only).
    ///
    /// This is a lookup that does not create groups or perform validation.
    ///
    /// Use Case: when you need to check if a group exists before deciding
    /// whether to validate (address family, SSM requirements, etc.).
    ///
    /// Returns `ObjectNotFound` if the group doesn't exist.
    pub(crate) async fn resolve_multicast_group_identifier(
        &self,
        opctx: &OpContext,
        identifier: &multicast::MulticastGroupIdentifier,
    ) -> Result<MulticastGroupUuid, external::Error> {
        let selector = multicast::MulticastGroupSelector {
            multicast_group: identifier.clone(),
        };
        let group_lookup =
            self.multicast_group_lookup(opctx, &selector).await?;
        let (.., db_group) =
            group_lookup.fetch_for(authz::Action::Read).await?;
        Ok(MulticastGroupUuid::from_untyped_uuid(db_group.identity.id))
    }

    /// Resolve a multicast group identifier to a UUID, with source IP support.
    ///
    /// This is the preferred method for resolving multicast group identifiers
    /// when source IPs may be provided (from `MulticastGroupJoinSpec`).
    ///
    /// Validates the sources against the resolved group's IP address.
    ///
    /// - Address family match (IPv4 sources for IPv4 group, etc.)
    /// - SSM requirements ([`mcast::is_ssm_address`] addresses require sources)
    ///
    /// # Source IPs Semantics
    ///
    /// - No sources (`None` or an empty list) → only valid for ASM addresses.
    ///   Callers that keep an existing member's sources skip resolution for
    ///   that member.
    /// - A non-empty list → set sources (required for SSM addresses)
    ///
    /// The address range determines SSM vs ASM mode, not the presence of sources.
    /// SSM addresses ([`mcast::is_ssm_address`]) always require sources.
    ///
    /// # Behavior
    ///
    /// - **IP identifier**: Auto-creates the group if it doesn't exist
    /// - **Name identifier**: Auto-creates if default pool exists, otherwise must exist
    /// - **ID identifier**: Group must already exist (UUID implies existing resource)
    ///
    /// # Errors
    ///
    /// - Address family mismatch between group and source IPs
    /// - SSM address without sources (any identifier type)
    /// - Multiple default pools with different IP versions without `ip_version`
    pub(crate) async fn resolve_multicast_group_identifier_with_sources(
        &self,
        opctx: &OpContext,
        params: &MulticastJoinParams,
    ) -> Result<MulticastJoin, external::Error> {
        let sources = params.sources.as_deref();
        match &params.group {
            multicast::MulticastGroupIdentifier::Ip(ip) => {
                self.resolve_or_create_group_by_ip(opctx, *ip, sources).await
            }
            multicast::MulticastGroupIdentifier::Name(name) => {
                // Name-based: implicit auto-create if default pool exists.
                self.resolve_or_create_group_by_name(
                    opctx,
                    name.clone().into(),
                    sources,
                    params.ip_version,
                )
                .await
            }
            multicast::MulticastGroupIdentifier::Id(id) => {
                // ID-based: lookup only (UUID implies existing resource).
                self.resolve_group_by_id(opctx, *id, sources).await
            }
        }
    }

    /// Remove an instance from a multicast group.
    ///
    /// # Authorization
    ///
    /// Requires `Read` on the group and `Modify` on the instance.
    ///
    /// # Behavior
    ///
    /// - **Idempotent**: Returns success if the member doesn't exist
    /// - **Implicit deletion**: If this was the last member, marks the group
    ///   for deletion (reconciler completes cleanup)
    pub(crate) async fn instance_leave_multicast_group(
        self: &Arc<Self>,
        opctx: &OpContext,
        group_lookup: &lookup::MulticastGroup<'_>,
        instance_lookup: &lookup::Instance<'_>,
    ) -> DeleteResult {
        // Check if multicast is enabled - if not, skip member removal
        if !self.multicast_enabled() {
            return Err(external::Error::invalid_request(
                "multicast functionality is currently disabled",
            ));
        }

        // Authorize: Modify on instance (checked first), Read on group
        let (.., authz_instance) =
            instance_lookup.lookup_for(authz::Action::Modify).await?;
        let (.., authz_group) =
            group_lookup.lookup_for(authz::Action::Read).await?;

        // Idempotent: if member doesn't exist, return success
        let member = match self
            .db_datastore
            .multicast_group_member_get_by_group_and_instance(
                opctx,
                MulticastGroupUuid::from_untyped_uuid(authz_group.id()),
                InstanceUuid::from_untyped_uuid(authz_instance.id()),
            )
            .await?
        {
            Some(member) => member,
            None => {
                return Ok(());
            }
        };

        self.db_datastore
            .multicast_group_member_delete_by_id(opctx, member.id)
            .await?;

        // Atomically mark group for deletion if this was the last member.
        // The NOT EXISTS guard in the datastore method prevents race conditions
        // where a concurrent join could slip in between a "list members" check
        // and the mark-for-removal call.
        if self
            .db_datastore
            .mark_multicast_group_for_removal_if_no_members(
                opctx,
                MulticastGroupUuid::from_untyped_uuid(authz_group.id()),
            )
            .await?
        {
            debug!(
                opctx.log,
                "marked multicast group for removal (last member left)";
                "group_id" => %authz_group.id(),
            );
        }

        // Activate reconciler to process the member removal (and group deletion if applicable)
        self.background_tasks.task_multicast_reconciler.activate();
        Ok(())
    }

    /// List members of a multicast group, both instances and instrumentation
    /// probes.
    ///
    /// # Authorization
    ///
    /// Requires `ListChildren` on the multicast group (fleet-scoped). Does not
    /// check permissions on the instance or probe behind each member.
    ///
    /// This asymmetry is intentional:
    /// - **Listing members**: Allows discovery of group membership across projects
    /// - **Adding/removing members**: Requires `Modify` on the specific instance
    ///   (project-scoped), so users can only manage their own instances
    ///
    /// Note: When unauthorized users attempt to add/remove instances they don't
    /// have access to, the instance lookup fails with 404 (not 403) to prevent
    /// information leakage about instances in inaccessible projects.
    pub(crate) async fn multicast_group_members_list(
        &self,
        opctx: &OpContext,
        group_lookup: &lookup::MulticastGroup<'_>,
        pagparams: &DataPageParams<'_, uuid::Uuid>,
    ) -> ListResultVec<db::model::MulticastGroupMember> {
        let (.., group_id) =
            group_lookup.lookup_for(authz::Action::ListChildren).await?;
        self.db_datastore
            .multicast_group_members_list(
                opctx,
                MulticastGroupUuid::from_untyped_uuid(group_id.id()),
                pagparams,
            )
            .await
    }

    /// List all multicast group memberships for an instance.
    ///
    /// Active-only: returns memberships that have not been soft-deleted
    /// (i.e., `time_deleted IS NULL`). For diagnostics that require
    /// historical memberships, query the datastore with
    /// `include_removed = true`.
    pub(crate) async fn instance_list_multicast_groups(
        &self,
        opctx: &OpContext,
        instance_lookup: &lookup::Instance<'_>,
        pagparams: &DataPageParams<'_, uuid::Uuid>,
    ) -> ListResultVec<multicast::InstanceMulticastMember> {
        let (.., authz_instance) =
            instance_lookup.lookup_for(authz::Action::Read).await?;
        self.db_datastore
            .multicast_group_members_list_by_instance(
                opctx,
                InstanceUuid::from_untyped_uuid(authz_instance.id()),
                pagparams,
            )
            .await?
            .into_iter()
            .map(instance_multicast_member)
            .collect()
    }
}

pub(crate) fn invalid_stored_address(
    err: StoredMulticastIpError,
) -> external::Error {
    external::Error::internal_error(InlineErrorChain::new(&err).to_string())
}

/// Join parameters with each source IP and any explicit group IP already
/// validated.
///
/// Address-family matching and SSM requirements are checked once the group
/// IP is known.
#[derive(Debug)]
pub(crate) struct MulticastJoinParams {
    group: multicast::MulticastGroupIdentifier,
    sources: Option<Vec<mcast::ExactSource>>,
    ip_version: Option<external::IpVersion>,
}

impl MulticastJoinParams {
    pub(crate) fn new(
        spec: &multicast::MulticastGroupJoinSpec,
    ) -> Result<Self, external::Error> {
        Ok(Self {
            group: spec.group.clone(),
            sources: exact_sources(spec.source_ips.as_deref())?,
            ip_version: spec.ip_version,
        })
    }

    pub(crate) fn group(&self) -> &multicast::MulticastGroupIdentifier {
        &self.group
    }
}

fn instance_multicast_member(
    member: db::model::MulticastGroupMember,
) -> Result<multicast::InstanceMulticastMember, external::Error> {
    let member = multicast::MulticastGroupMember::from(member);
    // Callers pass in members from an instance-only query or from the
    // instance attachment. A probe member existing here means a broken query
    // filter or problematic data.
    multicast::InstanceMulticastMember::try_from(member).map_err(|probe| {
        external::Error::internal_error(&format!(
            "multicast group member {} of group {} has probe parent {}, \
             expected an instance",
            probe.identity.id, probe.multicast_group_id, probe.probe_id
        ))
    })
}

fn exact_sources(
    source_ips: Option<&[IpAddr]>,
) -> Result<Option<Vec<mcast::ExactSource>>, external::Error> {
    source_ips
        .map(|ips| {
            ips.iter()
                .map(|ip| mcast::ExactSource::new(*ip))
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()
        .map_err(|err| {
            external::Error::invalid_request(
                InlineErrorChain::new(&err).to_string(),
            )
        })
}

fn check_sources(
    group_ip: mcast::ExternalMulticastIp,
    sources: Option<&[mcast::ExactSource]>,
) -> Result<Option<mcast::SourceFilter>, external::Error> {
    let entries = sources.map(|sources| {
        sources
            .iter()
            .copied()
            .map(mcast::SourceEntry::Exact)
            .collect::<Vec<_>>()
    });
    let filter =
        mcast::SourceFilter::from_entries(group_ip, entries.as_deref())
            .map_err(|err| {
                external::Error::invalid_request(
                    InlineErrorChain::new(&err).to_string(),
                )
            })?;
    Ok(sources.map(|_| filter))
}

#[derive(Clone, Debug)]
pub(crate) struct MulticastJoin {
    group_id: MulticastGroupUuid,
    sources: Option<mcast::SourceFilter>,
}

impl MulticastJoin {
    fn new(
        group_id: uuid::Uuid,
        group_ip: mcast::ExternalMulticastIp,
        sources: Option<&[mcast::ExactSource]>,
    ) -> Result<Self, external::Error> {
        Ok(Self {
            group_id: MulticastGroupUuid::from_untyped_uuid(group_id),
            sources: check_sources(group_ip, sources)?,
        })
    }

    pub(crate) fn group_id(&self) -> MulticastGroupUuid {
        self.group_id
    }

    pub(crate) fn source_ips(&self) -> Option<Vec<IpAddr>> {
        self.sources.as_ref().map(|filter| match filter {
            mcast::SourceFilter::Any => Vec::new(),
            mcast::SourceFilter::Exact(sources) => {
                sources.as_slice().iter().map(mcast::ExactSource::ip).collect()
            }
        })
    }
}

/// Generate a group name from an IP address (e.g., "mcast-224-1-2-3").
fn generate_group_name_from_ip(
    ip: IpAddr,
) -> Result<omicron_common::api::external::Name, external::Error> {
    let name_str = match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, d] = v4.octets();
            format!("mcast-{a}-{b}-{c}-{d}")
        }
        IpAddr::V6(v6) => {
            // Use segments for consistent formatting (avoids :: compression issues)
            let segs = v6.segments();
            format!(
                "mcast-{:x}-{:x}-{:x}-{:x}-{:x}-{:x}-{:x}-{:x}",
                segs[0],
                segs[1],
                segs[2],
                segs[3],
                segs[4],
                segs[5],
                segs[6],
                segs[7]
            )
        }
    };
    name_str.parse().map_err(|_| {
        external::Error::internal_error(&format!(
            "IP should be valid as group name: {ip}"
        ))
    })
}

#[cfg(test)]
pub(crate) fn group_ip_strategy()
-> impl proptest::strategy::Strategy<Value = mcast::ExternalMulticastIp> {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use proptest::prelude::*;

    prop_oneof![
        any::<u32>().prop_map(|bits| {
            IpAddr::V4(Ipv4Addr::from(0xe000_0000 | (bits >> 4)))
        }),
        (0u32..=0x00ff_ffff)
            .prop_map(|bits| IpAddr::V4(Ipv4Addr::from(0xe800_0000 | bits))),
        any::<u128>().prop_map(|bits| {
            IpAddr::V6(Ipv6Addr::from((0xff_u128 << 120) | (bits >> 8)))
        }),
        (
            proptest::sample::select(vec![0xff30u16, 0xffb0]),
            0u16..=0xf,
            any::<u8>(),
            any::<u64>(),
        )
            .prop_map(|(flags, scope, reserved, group)| {
                IpAddr::V6(Ipv6Addr::from(
                    (u128::from(flags | scope) << 112)
                        | (u128::from(reserved) << 104)
                        | u128::from(group),
                ))
            }),
    ]
    .prop_filter_map("dendrite rejects the group address", |addr| {
        mcast::ExternalMulticastIp::new(addr).ok()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use omicron_uuid_kinds::ProbeUuid;

    fn assert_sources(
        group_ip: mcast::ExternalMulticastIp,
        source_ips: Option<&[IpAddr]>,
        accepted: bool,
    ) {
        match (
            exact_sources(source_ips)
                .and_then(|srcs| check_sources(group_ip, srcs.as_deref())),
            accepted,
        ) {
            (Ok(_), true) | (Err(_), false) => {}
            (Ok(_), false) => panic!(
                "{group_ip} with sources {source_ips:?}: expected rejection, \
                 received acceptance"
            ),
            (Err(err), true) => panic!(
                "{group_ip} with sources {source_ips:?}: expected acceptance, \
                 received {}",
                InlineErrorChain::new(&err)
            ),
        }
    }

    #[test]
    fn test_join_keeps_update_source_semantics() {
        let group_ip = mcast::ExternalMulticastIp::new(
            "224.1.0.1".parse().expect("valid address"),
        )
        .expect("valid ASM group");
        let source: IpAddr = "10.0.0.1".parse().expect("valid address");
        let group_id = MulticastGroupUuid::new_v4();

        for source_ips in [None, Some(Vec::new()), Some(vec![source])] {
            let sources =
                exact_sources(source_ips.as_deref()).expect("valid sources");
            let join = MulticastJoin::new(
                group_id.into_untyped_uuid(),
                group_ip,
                sources.as_deref(),
            )
            .expect("ASM accepts any source list");
            assert_eq!(join.group_id(), group_id);
            assert_eq!(join.source_ips(), source_ips);
        }
    }

    #[test]
    fn test_member_sources_required_only_for_ssm() {
        let source: IpAddr = "224.0.0.1".parse().expect("valid address");
        assert!(exact_sources(Some(&[source])).is_err());

        for (addr, requires_sources) in [
            ("ffbe::1", true),
            ("ff3e:1000::1", true),
            ("ffbe:1000::1", true),
            ("ff3e:1::1", false),
            ("ff3e:38:2001:db8::1", false),
        ] {
            let parsed = addr
                .parse()
                .unwrap_or_else(|err| panic!("failed to parse {addr}: {err}"));
            let group_ip = mcast::ExternalMulticastIp::new(parsed)
                .unwrap_or_else(|err| panic!("{addr} should be valid: {err}"));
            assert_sources(group_ip, None, !requires_sources);
            assert_sources(group_ip, Some(&[]), !requires_sources);
            let srcs = ["2001:db8::1"
                .parse()
                .unwrap_or_else(|err| panic!("failed to parse source: {err}"))];
            assert_sources(group_ip, Some(&srcs), true);
        }
    }

    fn member_row(
        parent: db::model::MemberParentRef,
    ) -> db::model::MulticastGroupMember {
        db::model::MulticastGroupMember::new(
            uuid::Uuid::new_v4(),
            uuid::Uuid::new_v4(),
            ipnetwork::IpNetwork::from(IpAddr::from([224, 1, 1, 1])),
            parent,
            None,
            Vec::new(),
        )
    }

    #[test]
    fn test_instance_multicast_member_rejects_probe_parent() {
        let instance_id = InstanceUuid::new_v4();
        let member = instance_multicast_member(member_row(
            db::model::MemberParentRef::Instance(instance_id),
        ))
        .expect("instance parent should convert");
        assert_eq!(member.instance_id, instance_id.into_untyped_uuid());

        let err = instance_multicast_member(member_row(
            db::model::MemberParentRef::Probe(ProbeUuid::new_v4()),
        ))
        .expect_err("probe parent should be rejected");
        assert!(
            matches!(err, external::Error::InternalError { .. }),
            "Received: {err:?}"
        );
    }
}
