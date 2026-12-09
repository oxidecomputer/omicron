// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::datastore::SledExpungeRequestCreateOutcome;
use nexus_db_queries::db::datastore::SledExpungeValidation;
use nexus_db_queries::db::model::Sled;
use nexus_sled_expunge::SledExpungeInventoryPresence;
use nexus_types::external_api::sled;
use nexus_types::identity::Asset;
use nexus_types::sled_expunge::SledExpungeCreationPresence;
use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
use nexus_types::sled_expunge::SledExpungeRefusal;
use nexus_types::sled_expunge::SledExpungeRequestCreateError;
use omicron_common::api::external::Error;
use omicron_uuid_kinds::SledUuid;
use slog_error_chain::InlineErrorChain;

impl super::Nexus {
    pub(crate) async fn sled_expunge_request_create(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
        acknowledged_serial: &str,
        override_limits: &sled::SledExpungeLimitOverrides,
    ) -> Result<sled::SledExpungeResponse, SledExpungeRequestCreateError> {
        let (authz_sled, sled) = self
            .sled_lookup(opctx, &sled_id)
            .map_err(SledExpungeRequestCreateError::Other)?
            .fetch_for(authz::Action::Modify)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;

        let authz_tq = authz::TrustQuorumConfig::for_rack_id(sled.rack_id());
        let validation = self
            .db_datastore
            .sled_expunge_request_validate(
                opctx,
                &authz_sled,
                &authz_tq,
                acknowledged_serial,
            )
            .await?;
        let outcome = match validation {
            SledExpungeValidation::Existing(request) => {
                // There was an existing expunge request for this sled.
                SledExpungeRequestCreateOutcome::Existing { request }
            }
            SledExpungeValidation::Proceed { sled } => {
                // Refuse to expunge a sled whose disks hold more Crucible data
                // than the system can safely repair at once.
                self.sled_expunge_check_limits(opctx, sled_id, override_limits)
                    .await?;
                let presence =
                    self.sled_expunge_creation_presence(opctx, &sled).await?;
                self.db_datastore
                    .sled_expunge_request_create(
                        opctx,
                        &authz_sled,
                        &authz_tq,
                        acknowledged_serial,
                        presence,
                    )
                    .await?
            }
        };

        let (request, removal_config) = match outcome {
            SledExpungeRequestCreateOutcome::Existing { request } => {
                // Poke the background task in case it's currently sleeping.
                self.background_tasks.task_sled_expunge.activate();
                return Ok(sled::SledExpungeResponse {
                    request: request.into(),
                    outcome: sled::SledExpungeResponseOutcome::Existing,
                });
            }
            SledExpungeRequestCreateOutcome::Created {
                request,
                removal_config,
            } => (request, removal_config),
        };

        // A failed TQ send is only logged here -- the call still succeeds.
        // Unfortunately, TQ reconfiguration is edge-triggered, not
        // level-triggered at the moment, and the removal config is already
        // `Preparing` in the DB, so failing the API call would clearly be
        // wrong. Instead we rely on `last_error`, after the needs-attention
        // threshold has passed, to tell the operator to abort and resubmit.
        // Sorry.
        //
        // TODO: There are several different ways to make this better (see
        // https://github.com/oxidecomputer/omicron/issues/12064):
        //
        // * Consider making TQ reconfiguration level-triggered, retrying if
        //   we want it to be in Preparing but the coordinator has lost its state
        //   (or this send failed, etc). But that is a somewhat involved change.
        // * Maybe even simpler, if the TQ coordinator doesn't have the state then
        //   abort in the TQ background task? That has a race that we'd have to
        //   carefully design for.
        if let Err(error) =
            self.tq_send_reconfigure(opctx, &removal_config).await
        {
            warn!(
                opctx.log,
                "failed to send sled expunge removal config to its \
                 coordinator";
                "sled_id" => %sled_id,
                "rack_id" => %removal_config.rack_id,
                "request_id" => %request.id,
                "epoch" => %removal_config.epoch,
                "error" => InlineErrorChain::new(&error),
            );
        }
        self.background_tasks.task_trust_quorum_manager.activate();
        self.background_tasks.task_sled_expunge.activate();

        Ok(sled::SledExpungeResponse {
            request: request.into(),
            outcome: sled::SledExpungeResponseOutcome::Created,
        })
    }

    /// Checks that expunging the given sled would not start more Crucible
    /// repairs than allowed
    ///
    /// Expunging disks hosting too many Crucible regions and region snapshots
    /// at once can result in overload that can bring the control plane down
    /// (see oxidecomputer/omicron#8520).  This check refuses requests where the
    /// sled's in-service disks hold more of these resources than
    /// `override_limits.max_crucible_resources`, which defaults to
    /// [`sled::DEFAULT_MAX_CRUCIBLE_RESOURCES`].
    ///
    /// Note that this check doesn't take into account repairs that are already
    /// ongoing.  Operators are expected to use the `expunge_precheck` API to
    /// check for this first.
    ///
    /// If a user runs into this, support will be required to expunge individual
    /// disks one-at-a-time using `omdb`.
    async fn sled_expunge_check_limits(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
        override_limits: &sled::SledExpungeLimitOverrides,
    ) -> Result<(), SledExpungeRequestCreateError> {
        let sled::SledExpungeLimitOverrides { max_crucible_resources } =
            *override_limits;
        let num_resources = self
            .db_datastore
            .crucible_resources_on_sled_disks(opctx, sled_id)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?
            .total();
        if num_resources > u64::from(max_crucible_resources) {
            return Err(SledExpungeRequestCreateError::Refused(
                SledExpungeRefusal::TooManyCrucibleResources {
                    sled_id,
                    num_resources,
                    limit: max_crucible_resources,
                },
            ));
        }

        if num_resources > u64::from(sled::DEFAULT_MAX_CRUCIBLE_RESOURCES) {
            warn!(
                opctx.log,
                "sled exceeds the default limit on Crucible resources for \
                 expungement, but proceeding because the operator raised the \
                 limit";
                "sled_id" => %sled_id,
                "num_resources" => num_resources,
                "default_limit" => sled::DEFAULT_MAX_CRUCIBLE_RESOURCES,
                "limit" => max_crucible_resources,
            );
        }

        Ok(())
    }

    /// Finds the location of the sled at the time its expunge request is
    /// created.
    ///
    /// This only uses the latest inventory collection. If the sled isn't found
    /// in it, then the background task will perform a rack-wide scan to look
    /// for the sled.
    ///
    /// Returns an error if:
    ///
    /// * [`SledExpungeInventoryPresence::for_collection`] fails; for more
    ///   information about the circumstances where that can happen, see its
    ///   documentation.
    /// * There's no inventory collection yet. The caller can retry after the
    ///   first collection.
    async fn sled_expunge_creation_presence(
        &self,
        opctx: &OpContext,
        sled: &Sled,
    ) -> Result<SledExpungeCreationPresence, SledExpungeRequestCreateError>
    {
        let sled_id = sled.id();
        let rack_id = sled.rack_id();
        let baseboard_id = &sled.baseboard_id();
        let Some(collection) = self.inventory_load_rx().borrow().clone() else {
            return Err(SledExpungeRequestCreateError::Other(Error::unavail(
                &format!(
                    "cannot locate sled {sled_id} for expunge: no inventory \
                     collection exists yet; retry after the first collection"
                ),
            )));
        };
        let inventory_presence = SledExpungeInventoryPresence::for_collection(
            &collection,
            rack_id,
            sled_id,
            baseboard_id,
        )?;
        match inventory_presence {
            SledExpungeInventoryPresence::InCubby { sp_slot } => {
                Ok(SledExpungeCreationPresence::Present {
                    sp_slot,
                    source: SledExpungeCreationSpSlotSource::Inventory,
                })
            }
            SledExpungeInventoryPresence::InOtherRack {
                sp_rack_id,
                sp_slot,
            } => {
                warn!(
                    opctx.log,
                    "the latest inventory collection has the sled's SP in \
                     another rack, creating its expunge request with the sled \
                     absent";
                    "sled_id" => %sled_id,
                    "rack_id" => %rack_id,
                    "sp_rack_id" => %sp_rack_id,
                    "sp_slot" => sp_slot,
                    "collection_id" => %collection.id,
                );
                Ok(SledExpungeCreationPresence::Absent)
            }
            SledExpungeInventoryPresence::NotInInventory => {
                info!(
                    opctx.log,
                    "sled not in the latest inventory collection, creating \
                     its expunge request with the sled absent";
                    "sled_id" => %sled_id,
                    "collection_id" => %collection.id,
                );
                Ok(SledExpungeCreationPresence::Absent)
            }
        }
    }
}
