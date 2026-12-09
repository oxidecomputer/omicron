// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Background task for automatically adopting physical disks.
//!
//! Removable disks may be arbitrarily attached and detached from
//! Oxide racks. When this happens, if they had not previously
//! been part of a cluster, they need to be explicitly added
//! to become usable.
//!
//! In the future, this may become more explicitly operator-controlled.

use crate::app::CONTROL_PLANE_STORAGE_BUFFER;
use crate::app::background::BackgroundTask;
use futures::FutureExt;
use futures::future::BoxFuture;
use nexus_db_model::PhysicalDisk;
use nexus_db_model::Zpool;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_types::internal_api::background::PhysicalDiskAdoptionStatus;
use nexus_types::inventory::Collection;
use omicron_common::api::external;
use omicron_uuid_kinds::CollectionUuid;
use omicron_uuid_kinds::ZpoolUuid;
use serde_json::json;
use slog_error_chain::InlineErrorChain;
use std::sync::Arc;
use tokio::sync::watch;

pub struct PhysicalDiskAdoption {
    datastore: Arc<DataStore>,
    disable: bool,
    rx_inventory_collection: watch::Receiver<Option<Arc<Collection>>>,
}

impl PhysicalDiskAdoption {
    pub fn new(
        datastore: Arc<DataStore>,
        rx_inventory_collection: watch::Receiver<Option<Arc<Collection>>>,
        disable: bool,
    ) -> Self {
        PhysicalDiskAdoption { datastore, disable, rx_inventory_collection }
    }

    /// Insert disks and zpools for any adoptable physical disks
    async fn physical_disk_adopt(
        &self,
        opctx: &OpContext,
        collection_id: CollectionUuid,
        status: &mut PhysicalDiskAdoptionStatus,
    ) -> serde_json::Value {
        let result = self
            .datastore
            .physical_disk_adoptable_list(opctx, collection_id)
            .await;

        let adoptable = match result {
            Ok(adoptable) => adoptable,
            Err(err) => {
                let err = InlineErrorChain::new(&err);
                warn!(
                    &opctx.log,
                    "Physical Disk Adoption: \
                     failed to query for insertable disks";
                    &err,
                );
                let err = format!("failed to query database: {err}");
                status.errors.push(err);
                return json!(status);
            }
        };

        for inv_disk in adoptable {
            let sled_id = inv_disk.sled_id.into();
            let disk = PhysicalDisk::new(inv_disk);

            let zpool = Zpool::new(
                ZpoolUuid::new_v4(),
                sled_id,
                disk.id(),
                CONTROL_PLANE_STORAGE_BUFFER.into(),
            );

            let result = self
                .datastore
                .physical_disk_and_zpool_insert(opctx, disk.clone(), zpool)
                .await;

            if let Err(err) = result {
                // Skip reporting the error if we get back a `NotFound`.
                // This means that another nexus concurrently added the
                // disk or that the adoption request was deleted. We
                // don't want to report mistakenly one way or another and
                // so we just continue here.
                if let external::Error::NotFound { .. } = err {
                    continue;
                }

                let err = InlineErrorChain::new(&err);
                warn!(
                    &opctx.log,
                    "Physical Disk Adoption: \
                     failed to insert new disk and zpool";
                    &err,
                );
                let msg = format!(
                    "failed to insert disk/zpool: {err}; disk = {disk:#?}",
                );
                status.errors.push(msg);
            } else {
                status.disks_added += 1;

                info!(
                    &opctx.log,
                    "Physical Disk Adoption: \
                     Successfully added a new disk and zpool";
                    "disk" => #?disk
                );
            }
        }

        json!(status)
    }
}

impl BackgroundTask for PhysicalDiskAdoption {
    fn activate<'a>(
        &'a mut self,
        opctx: &'a OpContext,
    ) -> BoxFuture<'a, serde_json::Value> {
        async {
            let mut status = PhysicalDiskAdoptionStatus::default();
            if self.disable {
                status.errors.push("task disabled".to_owned());
                return json!(status);
            }

            // Grab the most-recently-loaded collection ID. The ID is `Copy`, so
            // we can grab it and then unlock the watch channel.
            let Some(collection_id) = self
                .rx_inventory_collection
                .borrow_and_update()
                .as_ref()
                .map(|c| c.id)
            else {
                warn!(
                    &opctx.log,
                    "Physical Disk Adoption: skipped";
                    "reason" => "no inventory"
                );
                status.errors.push("no inventory".to_owned());
                return json!(status);
            };

            // We only force manual re-adoption of expunged disks currently.
            // In the future we wish to enable manual adoption of all disks
            // for security reasons. Doing this now would be a somewhat large
            // undertaking and unergonomic if done naively. The naive approach
            // would require users to have to issue adoption requests for up to
            // 10 disks when they add a new sled to a rack.
            //
            // However, we also don't want to bifurcate the code paths that
            // check to see if adoption is enabled. Therefore in the case of
            // new disks we automatically fill in an adoption request as if an
            // operator had done so manually via the external API.
            if let Err(err) = self
                .datastore
                .physical_disk_enable_adoption_for_all_new_disks_in_inventory(
                    opctx,
                    collection_id,
                )
                .await
            {
                let err = InlineErrorChain::new(&err);
                warn!(
                    &opctx.log,
                    "Physical Disk Adoption: \
                     failed to enable adoption for new disks";
                    &err,
                );

                // We still want to adopt disks that already are enabled for
                // adoption below so we fall through.
            }

            // NOTE: the previous datastore call to enable disk adoption for new
            // disks will filter out disks on racks that have `initialized` set
            // to `false`, which is important so that this background task
            // doesn't race with RSS and try to automatically add the same disks
            // RSS is trying to add before it gets a chance to do it. HOWEVER...
            // this next call does no such filtering. Currently this is fine,
            // because the only other way to insert an adoption request is via
            // the `physical_disk_enable_adoption` external Nexus API, and the
            // external API isn't enabled until RSS handoff completes.
            //
            // If we ever add another way to make adoption requests that's
            // doable for a rack with `initialized` set to `false` (including,
            // potentially, if we change the way multirack adoption works so
            // that there's a phase where the `rack` row is set to `false`
            // before we finish work related to completing the rack adoption)
            // then we may need to revisit this.
            self.physical_disk_adopt(opctx, collection_id, &mut status).await
        }
        .boxed()
    }
}
