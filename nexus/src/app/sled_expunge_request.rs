// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::app::sled_expunge_mgs::RackMgs;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::datastore::SledExpungeRequestCreateOutcome;
use nexus_db_queries::db::datastore::SledExpungeValidation;
use nexus_db_queries::db::model::Sled;
use nexus_networking::GatewaysByRack;
use nexus_networking::RackGateways;
use nexus_networking::UnknownGateway;
use nexus_sled_expunge::RackCubbyScan;
use nexus_sled_expunge::SledExpungeInventoriedCubbies;
use nexus_sled_expunge::SledExpungeInventoryPresence;
use nexus_sled_expunge::SledExpungeLivePresence;
use nexus_types::external_api::sled as views;
use nexus_types::identity::Asset;
use nexus_types::sled_expunge::SledExpungeCreationPresence;
use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
use nexus_types::sled_expunge::SledExpungeRefusal;
use nexus_types::sled_expunge::SledExpungeRequest;
use nexus_types::sled_expunge::SledExpungeRequestCreateError;
use omicron_common::api::external::Error;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use slog_error_chain::InlineErrorChain;
use swrite::SWrite;
use swrite::swrite;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SledExpungeRequestWithDisposition {
    pub(crate) request: SledExpungeRequest,
    pub(crate) disposition: views::SledExpungeRequestDisposition,
}

impl super::Nexus {
    pub(crate) async fn sled_expunge_request_create(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
        acknowledged_serial: &str,
    ) -> Result<SledExpungeRequestWithDisposition, SledExpungeRequestCreateError>
    {
        let (authz_sled, sled) = self
            .sled_lookup(opctx, &sled_id)
            .map_err(SledExpungeRequestCreateError::Other)?
            .fetch_for(authz::Action::Modify)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;
        let authz_tq = authz::TrustQuorumConfig::for_rack_id(sled.rack_id());
        // TODO-RAINCLAUDE: If the sled already has an unfinished request, this
        // call is a retry, and we answer it with that request here, before we
        // read inventory or probe MGS. The probe can return a 503 (for example,
        // when the sled is not in inventory and MGS is unreachable). A retry
        // shouldn't fail for that reason, because it doesn't need to know where
        // the sled is.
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
                return Ok(SledExpungeRequestWithDisposition {
                    request,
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

        Ok(SledExpungeRequestWithDisposition {
            request,
            disposition: views::SledExpungeRequestDisposition::Created,
        })
    }

    // TODO-RAINCLAUDE: Finds where the sled is at the time its expunge request
    // is created.
    //
    // The latest inventory collection is consulted first. If it has the sled's
    // SP in a sled cubby of this rack, that cubby is the answer, and MGS is not
    // contacted. The rack-wide check through MGS runs only when the sled is
    // absent from the collection, or when there is no collection.
    //
    // The possible results are:
    // * `Present` means the sled was found. It carries the cubby, and whether
    //   inventory or the live scan found it.
    // * `Absent` means the rack-wide check concluded that the sled is in no
    //   powered sled cubby.
    // * An error from `SledExpungeInventoryPresence::for_collection` is passed
    //   on. It is a 409 refusal, or a 500 if the collection is corrupt.
    // * A 409 is returned when the baseboard in some sled cubby can't be
    //   identified (see `SledExpungeRefusal::CubbiesUnidentified`).
    // * A 503 is returned when MGS can't be resolved, when no MGS reports this
    //   rack, or when no MGS returns a usable ignition list. The caller can
    //   retry.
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
        let latest_collection = self
            .db_datastore
            .inventory_get_latest_collection(opctx)
            .await
            .map_err(SledExpungeRequestCreateError::Other)?;
        let inventoried = match &latest_collection {
            Some(collection) => {
                match SledExpungeInventoryPresence::for_collection(
                    collection,
                    sled_id,
                    rack_id,
                    baseboard_id,
                )? {
                    SledExpungeInventoryPresence::InCubby { sp_slot } => {
                        return Ok(SledExpungeCreationPresence::Present {
                            sp_slot,
                            source: SledExpungeCreationSpSlotSource::Inventory,
                        });
                    }
                    SledExpungeInventoryPresence::NotInInventory => {}
                }
                // TODO-RAINCLAUDE: We pass the baseboards that the latest
                // collection found in this rack's sled cubbies, and the
                // rack-wide scan counts those cubbies as identified without an
                // `sp_get`. Without this, an SP that was inventoried but has
                // since stopped answering would leave its cubby unidentified,
                // and creation would return a 409 even though the collection
                // says that another baseboard is in that cubby.
                //
                // The collection can be stale, so a cubby that it says holds
                // another baseboard could hold our sled by now. That is safe,
                // because creation's answer isn't final. Once the removal
                // reaches `Committing`, the `sled_expunge` task checks again
                // that the sled is gone, and that check uses only what MGS
                // reports at that time.
                SledExpungeInventoriedCubbies::from_collection(
                    collection, rack_id,
                )
            }
            None => SledExpungeInventoriedCubbies::default(),
        };
        let rack_mgs = RackMgs::with_inventoried_cubbies(
            self.sled_expunge_creation_gateways(opctx, sled_id, rack_id)
                .await?,
            inventoried,
        );
        let log = &opctx.log;
        let presence = match rack_mgs.cubby_scan(log).await {
            RackCubbyScan::Scanned { mgs, identities } => {
                SledExpungeLivePresence::for_scan(
                    baseboard_id,
                    *mgs,
                    identities,
                )
            }
            RackCubbyScan::IgnitionUnavailable { failed_attempts } => {
                return Err(SledExpungeRequestCreateError::Other(
                    Error::unavail(&format!(
                        "sled expunge creation presence for sled {sled_id} \
                         (not in inventory): concluding that the sled is in \
                         no powered sled cubby needs the ignition state of \
                         rack {rack_id}, but no management gateway returned \
                         it: {:?}",
                        failed_attempts,
                    )),
                ));
            }
        };
        info!(
            log,
            "sled expunge creation: ran the rack-wide check for a sled that \
             is not in inventory";
            "sled_id" => %sled_id,
            "presence" => ?presence,
        );
        match presence {
            SledExpungeLivePresence::InCubby { slot } => {
                Ok(SledExpungeCreationPresence::Present {
                    sp_slot: slot,
                    source: SledExpungeCreationSpSlotSource::LiveScan,
                })
            }
            SledExpungeLivePresence::Absent { absence: _ } => {
                Ok(SledExpungeCreationPresence::Absent)
            }
            SledExpungeLivePresence::Unidentified { cubbies } => {
                Err(SledExpungeRequestCreateError::Refused(
                    SledExpungeRefusal::CubbiesUnidentified {
                        sled_id,
                        cubbies,
                    },
                ))
            }
        }
    }

    // TODO-RAINCLAUDE: Finds the MGSes of rack `rack_id`, for the rack-wide
    // check that creation runs when the latest collection doesn't place the
    // sled. Every failure is a 503, which the caller can retry.
    async fn sled_expunge_creation_gateways(
        &self,
        opctx: &OpContext,
        sled_id: SledUuid,
        rack_id: RackUuid,
    ) -> Result<RackGateways, SledExpungeRequestCreateError> {
        let log = &opctx.log;
        // TODO-RAINCLAUDE: The messages passed to `Error::unavail` below reach
        // only the Nexus log. `Error::unavail` takes an internal message, and
        // the message that the client sees for a 503 is always "Service
        // Unavailable". So these messages are written for engineers, and they
        // can include MGS addresses and errors.
        let gateways =
            GatewaysByRack::resolve_all_gateways(log, self.resolver())
                .await
                .map_err(|error| {
                    SledExpungeRequestCreateError::Other(Error::unavail(
                        &format!(
                            "sled expunge creation presence for sled \
                             {sled_id} (not in inventory): resolving MGS \
                             failed: {error:#}"
                        ),
                    ))
                })?;
        let Some(rack_gateways) = gateways.for_rack(&rack_id) else {
            let mut message = format!(
                "sled expunge creation presence for sled {sled_id} (not in \
                 inventory): no MGS reported rack {rack_id}"
            );
            let unknown = gateways.unknown();
            if !unknown.is_empty() {
                swrite!(
                    message,
                    "; {} MGS failed to report a rack ID: ",
                    unknown.len(),
                );
                let mut sep = "";
                for UnknownGateway { client, error } in unknown {
                    swrite!(
                        message,
                        "{sep}{}: {}",
                        client.addr,
                        InlineErrorChain::new(error),
                    );
                    sep = "; ";
                }
            }
            return Err(SledExpungeRequestCreateError::Other(Error::unavail(
                &message,
            )));
        };
        Ok(RackGateways { rack_id, gateways: rack_gateways.to_vec() })
    }
}
