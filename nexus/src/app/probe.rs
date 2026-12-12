// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::collections::HashSet;

use super::MAX_MULTICAST_GROUPS_PER_INSTANCE;
use nexus_db_lookup::lookup;
use nexus_db_model::Probe;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::datastore::ProbeMulticastMembership;
use nexus_types::external_api::ip_pool;
use nexus_types::external_api::multicast;
use nexus_types::external_api::probe;
use nexus_types::external_api::sled::SledPolicy;
use nexus_types::identity::Resource;
use omicron_common::api::external::Error;
use omicron_common::api::external::{
    CreateResult, DeleteResult, ListResultVec, LookupResult, NameOrId,
    http_pagination::PaginatedBy,
};
use slog::warn;
use slog_error_chain::InlineErrorChain;

impl super::Nexus {
    /// List the probes in the given project.
    pub(crate) async fn probe_list(
        &self,
        opctx: &OpContext,
        project_lookup: &lookup::Project<'_>,
        pagparams: &PaginatedBy<'_>,
    ) -> ListResultVec<probe::ProbeInfo> {
        let (.., authz_project) =
            project_lookup.lookup_for(authz::Action::ListChildren).await?;
        self.db_datastore.probe_list(opctx, &authz_project, pagparams).await
    }

    /// Get info about a particular probe.
    pub(crate) async fn probe_get(
        &self,
        opctx: &OpContext,
        project_lookup: &lookup::Project<'_>,
        name_or_id: &NameOrId,
    ) -> LookupResult<probe::ProbeInfo> {
        let (.., authz_project) =
            project_lookup.lookup_for(authz::Action::CreateChild).await?;
        self.db_datastore.probe_get(opctx, &authz_project, &name_or_id).await
    }

    /// Create a probe.
    ///
    /// This adds the probe to the data store, sets up the NAT state on the
    /// swtich, and notifies the sled-agent about the new probe.
    pub(crate) async fn probe_create(
        &self,
        opctx: &OpContext,
        project_lookup: &lookup::Project<'_>,
        new_probe_params: &probe::ProbeCreate,
    ) -> CreateResult<Probe> {
        let (.., authz_project) =
            project_lookup.lookup_for(authz::Action::CreateChild).await?;

        // Destructure pool_selector to get pool and ip_version
        let (pool, ip_version) = match &new_probe_params.pool_selector {
            ip_pool::PoolSelector::Explicit { pool } => {
                (Some(pool.clone()), None)
            }
            ip_pool::PoolSelector::Auto { ip_version } => (None, *ip_version),
        };

        // resolve NameOrId into authz::IpPool
        let pool = match pool {
            Some(pool) => Some(
                self.ip_pool_lookup(opctx, &pool)?
                    .lookup_for(authz::Action::CreateChild)
                    .await?
                    .0,
            ),
            None => None,
        };

        // First, check that the sled exists because resolving a multicast group by
        // name or IP address can create it outside the probe transaction.
        let (.., sled) =
            self.sled_lookup(opctx, &new_probe_params.sled)?.fetch().await?;
        if sled.policy() == SledPolicy::Expunged {
            return Err(Error::invalid_request(format!(
                "sled {} is expunged",
                new_probe_params.sled
            )));
        }

        let multicast_memberships = self
            .resolve_probe_multicast_memberships(
                opctx,
                &new_probe_params.multicast_groups,
            )
            .await?;

        let new_probe =
            Probe::from_create(new_probe_params, authz_project.id());
        let probe = self
            .db_datastore
            .probe_create(
                opctx,
                &authz_project,
                &new_probe,
                pool,
                ip_version.map(Into::into),
                &multicast_memberships,
            )
            .await?;
        if !multicast_memberships.is_empty() {
            self.background_tasks.task_multicast_reconciler.activate();
        }

        self.background_tasks.task_probe_distributor.activate();
        if let Err(e) = self.notify_probe_nat_change().await {
            warn!(
                opctx.log,
                "failed to notify dendrite after probe create";
                "probe_id" => %probe.id(),
                "error" => InlineErrorChain::new(&e),
            );
        }

        Ok(probe)
    }

    /// Delete a probe.
    ///
    /// This deletes the probe from the data store, tears down the associated
    /// NAT state, and tells the sled-agent to delete the probe zone.
    pub(crate) async fn probe_delete(
        &self,
        opctx: &OpContext,
        project_lookup: &lookup::Project<'_>,
        name_or_id: NameOrId,
    ) -> DeleteResult {
        let (.., authz_project) =
            project_lookup.lookup_for(authz::Action::CreateChild).await?;
        let probe_id = self
            .db_datastore
            .probe_fetch(opctx, &authz_project, &name_or_id)
            .await?
            .id();
        self.db_datastore.probe_delete(opctx, &authz_project, probe_id).await?;
        self.background_tasks.task_multicast_reconciler.activate();
        self.background_tasks.task_probe_distributor.activate();

        self.background_tasks.task_v2p_manager.activate();
        if let Err(e) = self.notify_probe_nat_change().await {
            warn!(
                opctx.log,
                "failed to notify dendrite after probe delete";
                "probe_id" => %probe_id,
                "error" => InlineErrorChain::new(&e),
            );
        }
        Ok(())
    }

    // TODO: Track which groups have been created. If membership resolution or
    // `DataStore::probe_create` fails, we mark groups that are still empty
    // for removal.
    async fn resolve_probe_multicast_memberships(
        &self,
        opctx: &OpContext,
        specs: &[multicast::MulticastGroupJoinSpec],
    ) -> Result<Vec<ProbeMulticastMembership>, Error> {
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        if !self.multicast_enabled() {
            return Err(Error::invalid_request(
                "multicast functionality is currently disabled",
            ));
        }
        // Use the same limit set for instance creation (see
        // `Nexus::project_create_instance` in `instance.rs`) to bound group
        // resolution and the number of membership writes for the probe
        // transaction.
        if specs.len() > MAX_MULTICAST_GROUPS_PER_INSTANCE {
            return Err(Error::invalid_request(&format!(
                "A probe may not join more than {} multicast groups",
                MAX_MULTICAST_GROUPS_PER_INSTANCE,
            )));
        }
        let mut memberships = Vec::with_capacity(specs.len());
        for spec in specs {
            let group_id = self
                .resolve_multicast_group_identifier_with_sources(
                    opctx,
                    &spec.group,
                    spec.source_ips.as_deref(),
                    spec.ip_version,
                )
                .await?;
            memberships.push(ProbeMulticastMembership {
                group_id,
                source_ips: spec.source_ips.clone().unwrap_or_default(),
            });
        }

        let group_ids: HashSet<_> =
            memberships.iter().map(|m| m.group_id).collect();
        if group_ids.len() != memberships.len() {
            return Err(Error::invalid_request(
                "Duplicate multicast group specified in request",
            ));
        }
        Ok(memberships)
    }
}
