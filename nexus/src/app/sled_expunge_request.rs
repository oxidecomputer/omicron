// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::datastore::SledExpungeRequestCreateOutcome;
use nexus_db_queries::db::datastore::SledExpungeValidation;
use nexus_db_queries::db::model::Sled;
use nexus_sled_expunge::SledExpungeInventoryPresence;
use nexus_types::external_api::sled as views;
use nexus_types::identity::Asset;
use nexus_types::sled_expunge::SledExpungeCreationPresence;
use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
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
    ) -> Result<views::SledExpungeResponse, SledExpungeRequestCreateError> {
        let (authz_sled, sled) = self
            .sled_lookup(opctx, &sled_id)
            .map_err(SledExpungeRequestCreateError::Other)?
            .fetch_for(authz::Action::Modify)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;
        let authz_tq = authz::TrustQuorumConfig::for_rack_id(sled.rack_id());
        // TODO-RAINCLAUDE: If the sled already has an unfinished request, this
        // call is a retry, and we answer it with that request here, before we
        // read inventory. The inventory check can refuse the call, for example
        // when the latest collection has the sled's SP in another rack. A
        // retry shouldn't fail for that reason, because it doesn't need to
        // know where the sled is.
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
                SledExpungeRequestCreateOutcome::Existing { request }
            }
            SledExpungeValidation::Proceed { sled } => {
                // TODO-RAINCLAUDE: This must refuse a new request while
                // Crucible regions are underreplicated, and it doesn't yet.
                // That's a blocker for this API. Expunging a sled while the
                // system is still re-replicating data from an earlier
                // expungement can leave a disk with too few copies to repair.
                // `expunge_precheck` already checks for this (expunged disks
                // that still hold Crucible data, and replacements in
                // progress), so we should reuse it here, and probably again in
                // the expunge step.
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
                // TODO-RAINCLAUDE: A retry doesn't send the removal config to
                // its coordinator again. The removal is sent only once, when
                // the request is first created. The doc on
                // `tq_send_reconfigure` asks for that, because a second send
                // can return a spurious error if the coordinator has lost its
                // in-memory state since the first one.
                //
                // A retry still activates `sled_expunge`, so that the task
                // looks at the request now rather than at its next periodic
                // activation.
                self.background_tasks.task_sled_expunge.activate();
                return Ok(views::SledExpungeResponse {
                    request: request.into(),
                    disposition: views::SledExpungeRequestDisposition::Existing,
                });
            }
            SledExpungeRequestCreateOutcome::Created {
                request,
                removal_config,
            } => (request, removal_config),
        };

        // TODO-RAINCLAUDE: A failed send is logged, and the call still
        // succeeds. The transaction that created the request and its removal
        // config has already committed, so an error here would tell the caller
        // that the call failed when a request now exists.
        //
        // After a failed send, the removal stays in `Preparing`. Once the
        // request is older than `REMOVAL_PREPARING_ATTENTION_THRESHOLD`, the
        // `sled_expunge` task sets the request's `last_error`, which tells the
        // operator to abort the removal and then submit a new request.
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

        Ok(views::SledExpungeResponse {
            request: request.into(),
            disposition: views::SledExpungeRequestDisposition::Created,
        })
    }

    // TODO-RAINCLAUDE: Finds where the sled is at the time its expunge request
    // is created, using only the latest inventory collection. Creation never
    // contacts MGS. If the collection doesn't place the sled, the request is
    // created with the sled absent, and the `sled_expunge` task checks the
    // whole rack for it after the trust quorum removal. If the task can't
    // establish where the sled is, the request waits, possibly forever, and
    // we accept that.
    //
    // The possible results are:
    // * `Present` means the collection has the sled's SP in a sled cubby of
    //   this rack.
    // * `Absent` means the collection has neither the sled's SP nor its sled
    //   agent.
    // * An error from `SledExpungeInventoryPresence::for_collection` is passed
    //   on. It is a 409 refusal, or a 500 if the collection is corrupt.
    // * A 503 is returned when there is no inventory collection yet. The
    //   caller can retry after the first collection.
    async fn sled_expunge_creation_presence(
        &self,
        opctx: &OpContext,
        sled: &Sled,
    ) -> Result<SledExpungeCreationPresence, SledExpungeRequestCreateError>
    {
        let sled_id = sled.id();
        let rack_id = sled.rack_id();
        let baseboard_id = &sled.baseboard_id();
        // TODO-RAINCLAUDE: We read the latest collection from the database, and
        // not from the inventory loader's watch channel, so that the presence
        // check sees the newest collection. The watch channel can be behind the
        // database, because the loader is a background task and has a new
        // collection only after it next runs.
        //
        // This matters because some of creation's 409s tell the operator to
        // retry after the next inventory collection. That only helps if the
        // retry sees that collection.
        let Some(collection) = self
            .db_datastore
            .inventory_get_latest_collection(opctx)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?
        else {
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
