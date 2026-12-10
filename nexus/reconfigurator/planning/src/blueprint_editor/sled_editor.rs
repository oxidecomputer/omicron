// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Support for editing the blueprint details of a single sled.

use crate::blueprint_builder::BpMupdateOverrideNotClearedReason;
use crate::blueprint_builder::BpMupdateOverrideNotSetReason;
use crate::blueprint_builder::EditedSledScalarEdits;
use crate::blueprint_builder::EnsureMupdateOverrideAction;
use crate::blueprint_builder::EnsureMupdateOverrideUpdatedZone;
use crate::blueprint_builder::SledEditCounts;
use crate::planner::NoopConvertGlobalIneligibleReason;
use crate::planner::NoopConvertSledEligible;
use crate::planner::NoopConvertSledIneligibleReason;
use crate::planner::NoopConvertSledInfoMut;
use crate::planner::NoopConvertSledStatus;
use crate::planner::SledPlannerRng;
use anyhow::anyhow;
use iddqd::IdOrdMap;
use iddqd::id_ord_map::Entry;
use illumos_utils::zpool::ZpoolName;
use measurements::MeasurementEditor;
use nexus_types::deployment::BlueprintDatasetConfig;
use nexus_types::deployment::BlueprintDatasetDisposition;
use nexus_types::deployment::BlueprintExpungedZoneAccessReason;
use nexus_types::deployment::BlueprintHostPhase2DesiredContents;
use nexus_types::deployment::BlueprintHostPhase2DesiredSlots;
use nexus_types::deployment::BlueprintMeasurements;
use nexus_types::deployment::BlueprintPhysicalDiskConfig;
use nexus_types::deployment::BlueprintPhysicalDiskDisposition;
use nexus_types::deployment::BlueprintSledConfig;
use nexus_types::deployment::BlueprintSledUpdateDisposition;
use nexus_types::deployment::BlueprintSledUpdateDispositionKind;
use nexus_types::deployment::BlueprintZoneConfig;
use nexus_types::deployment::BlueprintZoneImageSource;
use nexus_types::deployment::BlueprintZoneType;
use nexus_types::deployment::LastAllocatedSubnetIpOffset;
use nexus_types::deployment::PendingMgsUpdate;
use nexus_types::deployment::blueprint_zone_type;
use nexus_types::external_api::sled::SledState;
use omicron_common::address::Ipv6Subnet;
use omicron_common::address::SLED_PREFIX_LENGTH;
use omicron_common::disk::DatasetKind;
use omicron_generation_kinds::{
    SledConfigGeneration, UpdateDispositionGeneration,
};
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::MupdateOverrideUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::ZpoolUuid;
use scalar::ScalarEditor;
use sled_agent_types::disk::M2Slot;
use sled_agent_types::disk::PerDiskDatasetKind;
use sled_agent_types::inventory::MupdateOverrideBootInventory;
use sled_agent_types::inventory::WicketSshAuth;
use sled_agent_types::inventory::ZoneKind;
use std::mem;
use std::net::IpAddr;
use std::net::Ipv6Addr;
use strum::IntoEnumIterator;
use underlay_ip_allocator::SledUnderlayIpAllocator;

mod datasets;
mod disks;
mod host_phase_2;
mod measurements;
mod scalar;
mod underlay_ip_allocator;
mod wicket_ssh_auth;
mod zones;

pub use self::datasets::DatasetsEditError;
pub use self::datasets::MultipleDatasetsOfKind;
pub use self::disks::DisksEditError;
pub use self::wicket_ssh_auth::WicketSshAuthEditError;
pub use self::zones::ZonesEditError;

use self::datasets::DatasetsEditor;
use self::datasets::PartialDatasetConfig;
use self::disks::DisksEditor;
use self::host_phase_2::HostPhase2Editor;
use self::wicket_ssh_auth::WicketSshAuthEditor;
use self::zones::ZonesEditor;

#[derive(Debug, thiserror::Error)]
pub enum SledInputError {
    #[error("attempted to construct SledEditor for decommissioned sled")]
    DecommissionedSled,
    #[error(transparent)]
    MultipleDatasetsOfKind(#[from] MultipleDatasetsOfKind),
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DiskExpungeDetails {
    pub disk_id: PhysicalDiskUuid,
    pub did_expunge_disk: bool,
    pub num_datasets_expunged: usize,
    pub num_zones_expunged: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum SledEditError {
    #[error("editing a decommissioned sled is not allowed")]
    EditDecommissioned,
    #[error(
        "sled is not decommissionable: \
         disk {disk_id} (zpool {zpool_id}) is in service"
    )]
    NonDecommissionableDiskInService {
        disk_id: PhysicalDiskUuid,
        zpool_id: ZpoolUuid,
    },
    #[error(
        "sled is not decommissionable: \
         dataset {dataset_id} (kind {kind:?}) is in service"
    )]
    NonDecommissionableDatasetInService {
        dataset_id: DatasetUuid,
        kind: DatasetKind,
    },
    #[error(
        "sled is not decommissionable: \
         zone {zone_id} (kind {kind:?}) is not expunged"
    )]
    NonDecommissionableZoneNotExpunged {
        zone_id: OmicronZoneUuid,
        kind: ZoneKind,
    },
    #[error("failed to edit disks")]
    EditDisks(#[from] DisksEditError),
    #[error("failed to edit datasets")]
    EditDatasetsError(#[from] DatasetsEditError),
    #[error("failed to edit wicket ssh auth")]
    EditWicketSshAuth(#[from] WicketSshAuthEditError),
    #[error("failed to edit zones")]
    EditZones(#[from] ZonesEditError),
    #[error(
        "invalid configuration for zone {zone_id}: \
         filesystem root zpool ({fs_zpool}) and durable dataset zpool \
         ({dur_zpool}) should be the same"
    )]
    ZoneInvalidZpoolCombination {
        zone_id: OmicronZoneUuid,
        fs_zpool: ZpoolName,
        dur_zpool: ZpoolName,
    },
    #[error(
        "invalid configuration for zone {zone_id}: \
         zpool ({zpool}) is not present in this sled's disks"
    )]
    ZoneOnNonexistentZpool { zone_id: OmicronZoneUuid, zpool: ZpoolName },
    #[error("ran out of underlay IP addresses")]
    OutOfUnderlayIps,
    #[error(
        "noop conversion info's mupdate_override_id ({noop_id:?}) didn't \
        match cached value in blueprint ({blueprint_id})"
    )]
    NoopMupdateOverrideMismatch {
        noop_id: Option<MupdateOverrideUuid>,
        blueprint_id: MupdateOverrideUuid,
    },
}

/// Error returned by `SledEditor::ensure_mupdate_override`.
///
/// Distinct from [`SledEditError`] so that the caller can route the `Planner`
/// arm to `Error::Planner`.
#[derive(Debug, thiserror::Error)]
pub enum EnsureMupdateOverrideError {
    #[error(transparent)]
    SledEdit(#[from] SledEditError),
    #[error("programming error in planner")]
    Planner(#[source] anyhow::Error),
}

#[derive(Debug)]
pub struct SledEditor {
    underlay_ip_allocator: SledUnderlayIpAllocator,
    incoming_sled_agent_generation: SledConfigGeneration,
    incoming_update_disposition_generation: UpdateDispositionGeneration,
    update_disposition_kind: ScalarEditor<BlueprintSledUpdateDispositionKind>,
    zones: ZonesEditor,
    disks: DisksEditor,
    datasets: DatasetsEditor,
    remove_mupdate_override: ScalarEditor<Option<MupdateOverrideUuid>>,
    host_phase_2: HostPhase2Editor,
    measurements: MeasurementEditor,
    wicket_ssh_auth: WicketSshAuthEditor,
    debug_force_generation_bump: bool,
}

#[derive(Debug)]
pub(crate) struct EditedSled {
    pub config: BlueprintSledConfig,
    pub edit_counts: SledEditCounts,
    pub scalar_edits: EditedSledScalarEdits,
}

impl EditedSled {
    pub fn new(config: BlueprintSledConfig) -> Self {
        Self {
            config,
            edit_counts: SledEditCounts::zeroes(),
            scalar_edits: EditedSledScalarEdits::zeroes(),
        }
    }
}

impl SledEditor {
    pub fn for_existing(
        config: BlueprintSledConfig,
    ) -> Result<Self, SledInputError> {
        // We should only attempt to wrap active sleds in `SledEditor`s.
        match config.state {
            SledState::Active => (), // fallthrough
            SledState::Decommissioned => {
                return Err(SledInputError::DecommissionedSled);
            }
        }

        let zones =
            ZonesEditor::new(config.sled_agent_generation, config.zones);

        Ok(Self {
            underlay_ip_allocator: SledUnderlayIpAllocator::new(
                config.subnet,
                config.last_allocated_ip_subnet_offset,
            ),
            incoming_sled_agent_generation: config.sled_agent_generation,
            incoming_update_disposition_generation: config
                .update_disposition
                .generation,
            update_disposition_kind: ScalarEditor::new(
                config.update_disposition.kind,
            ),
            zones,
            disks: DisksEditor::new(config.sled_agent_generation, config.disks),
            datasets: DatasetsEditor::new(config.datasets)?,
            remove_mupdate_override: ScalarEditor::new(
                config.remove_mupdate_override,
            ),
            host_phase_2: HostPhase2Editor::new(config.host_phase_2),
            measurements: MeasurementEditor::new(config.measurements),
            wicket_ssh_auth: WicketSshAuthEditor::new(config.wicket_ssh_auth),
            debug_force_generation_bump: false,
        })
    }

    pub fn for_new_active(
        subnet: Ipv6Subnet<SLED_PREFIX_LENGTH>,
        wicket_ssh_auth: WicketSshAuth,
    ) -> Self {
        Self {
            underlay_ip_allocator: SledUnderlayIpAllocator::new(
                subnet,
                LastAllocatedSubnetIpOffset::initial(),
            ),
            incoming_sled_agent_generation: SledConfigGeneration::new(),
            incoming_update_disposition_generation:
                UpdateDispositionGeneration::new(),
            update_disposition_kind: ScalarEditor::new(
                BlueprintSledUpdateDispositionKind::Available,
            ),
            zones: ZonesEditor::empty(),
            disks: DisksEditor::empty(),
            datasets: DatasetsEditor::empty(),
            remove_mupdate_override: ScalarEditor::new(None),
            host_phase_2: HostPhase2Editor::new(
                BlueprintHostPhase2DesiredSlots::current_contents(),
            ),
            measurements: MeasurementEditor::new(
                BlueprintMeasurements::Unknown,
            ),
            wicket_ssh_auth: WicketSshAuthEditor::new(wicket_ssh_auth),
            debug_force_generation_bump: false,
        }
    }

    pub fn finalize(self) -> EditedSled {
        let (disks, disks_counts) = self.disks.finalize();
        let (datasets, datasets_counts) = self.datasets.finalize();
        let (zones, zones_counts) = self.zones.finalize();
        let changed_host_phase_2 = self.host_phase_2.is_modified();
        let mut sled_agent_generation = self.incoming_sled_agent_generation;
        let (measurements, measurement_counts) = self.measurements.finalize();

        let scalar_edits = EditedSledScalarEdits {
            debug_force_generation_bump: self.debug_force_generation_bump,
            remove_mupdate_override: self.remove_mupdate_override.is_modified(),
            wicket_ssh_auth: self.wicket_ssh_auth.is_modified(),
            update_disposition: self.update_disposition_kind.is_modified(),
        };

        let update_disposition = BlueprintSledUpdateDisposition {
            generation: if scalar_edits.update_disposition {
                self.incoming_update_disposition_generation.next()
            } else {
                self.incoming_update_disposition_generation
            },
            kind: self.update_disposition_kind.finalize(),
        };

        // Bump the generation if we made any changes of concern to sled-agent.
        if scalar_edits.has_edits()
            || disks_counts.has_nonzero_counts()
            || datasets_counts.has_nonzero_counts()
            || zones_counts.has_nonzero_counts()
            || changed_host_phase_2
            || measurement_counts.has_nonzero_counts()
        {
            sled_agent_generation = sled_agent_generation.next();
        }

        EditedSled {
            config: BlueprintSledConfig {
                state: SledState::Active,
                subnet: self.underlay_ip_allocator.subnet(),
                last_allocated_ip_subnet_offset: self
                    .underlay_ip_allocator
                    .last_allocated_ip_subnet_offset(),
                sled_agent_generation,
                disks,
                datasets,
                zones,
                remove_mupdate_override: self
                    .remove_mupdate_override
                    .finalize(),
                host_phase_2: self.host_phase_2.finalize(),
                measurements,
                update_disposition,
                wicket_ssh_auth: self.wicket_ssh_auth.finalize(),
            },
            edit_counts: SledEditCounts {
                disks: disks_counts,
                datasets: datasets_counts,
                zones: zones_counts,
                measurements: measurement_counts,
            },
            scalar_edits,
        }
    }

    pub fn decommission(self) -> Result<EditedSled, (Self, SledEditError)> {
        if let Err(err) = self.validate_decommisionable() {
            return Err((self, err));
        }

        let mut finalized = self.finalize();
        finalized.config.state = SledState::Decommissioned;
        Ok(finalized)
    }

    fn validate_decommisionable(&self) -> Result<(), SledEditError> {
        // A sled is only decommissionable if all its zones have been expunged
        // (i.e., there are no zones left with an in-service disposition).
        if let Some(zone) = self.in_service_zones().next() {
            return Err(SledEditError::NonDecommissionableZoneNotExpunged {
                zone_id: zone.id,
                kind: zone.zone_type.kind(),
            });
        }

        Ok(())
    }

    pub fn edit_counts(&self) -> SledEditCounts {
        SledEditCounts {
            disks: self.disks.edit_counts(),
            datasets: self.datasets.edit_counts(),
            zones: self.zones.edit_counts(),
            measurements: self.measurements.edit_counts(),
        }
    }

    pub fn subnet(&self) -> Ipv6Subnet<SLED_PREFIX_LENGTH> {
        self.underlay_ip_allocator.subnet()
    }

    pub fn alloc_underlay_ip(&mut self) -> Option<Ipv6Addr> {
        self.underlay_ip_allocator.alloc()
    }

    pub fn disks<F>(
        &self,
        filter: F,
    ) -> impl Iterator<Item = &BlueprintPhysicalDiskConfig>
    where
        F: FnMut(BlueprintPhysicalDiskDisposition) -> bool,
    {
        self.disks.disks(filter)
    }

    pub fn datasets<F>(
        &self,
        filter: F,
    ) -> impl Iterator<Item = &BlueprintDatasetConfig>
    where
        F: FnMut(BlueprintDatasetDisposition) -> bool,
    {
        self.datasets.datasets(filter)
    }

    /// Returns the remove_mupdate_override field for this sled.
    pub fn get_remove_mupdate_override(&self) -> Option<MupdateOverrideUuid> {
        *self.remove_mupdate_override.value()
    }

    pub fn in_service_zones(
        &self,
    ) -> impl Iterator<Item = &BlueprintZoneConfig> {
        self.zones.in_service_zones()
    }

    pub fn could_be_running_zones(
        &self,
    ) -> impl Iterator<Item = &BlueprintZoneConfig> {
        self.zones.could_be_running_zones()
    }

    pub fn expunged_zones(
        &self,
        reason: BlueprintExpungedZoneAccessReason,
    ) -> impl Iterator<Item = &BlueprintZoneConfig> {
        self.zones.expunged_zones(reason)
    }

    pub fn all_in_service_and_expunged_zones(
        &self,
        reason: BlueprintExpungedZoneAccessReason,
    ) -> impl Iterator<Item = &BlueprintZoneConfig> {
        self.zones.all_in_service_and_expunged_zones(reason)
    }

    pub fn incoming_sled_agent_generation(&self) -> SledConfigGeneration {
        self.incoming_sled_agent_generation
    }

    pub fn host_phase_2(&self) -> BlueprintHostPhase2DesiredSlots {
        self.host_phase_2.value()
    }

    pub fn measurements(&self) -> BlueprintMeasurements {
        self.measurements.value()
    }

    pub fn ensure_disk(
        &mut self,
        disk: BlueprintPhysicalDiskConfig,
        rng: &mut SledPlannerRng,
    ) -> Result<(), SledEditError> {
        let zpool = ZpoolName::new_external(disk.pool_id);

        self.disks.ensure(disk)?;

        // Every disk also gets each `PerDiskDatasetKind`.
        for kind in PerDiskDatasetKind::iter() {
            self.datasets.ensure_in_service(
                PartialDatasetConfig::for_per_disk_dataset(zpool, kind),
                rng,
            );
        }

        Ok(())
    }

    pub fn expunge_disk(
        &mut self,
        disk_id: &PhysicalDiskUuid,
    ) -> Result<DiskExpungeDetails, SledEditError> {
        let (did_expunge_disk, zpool_id) = self.disks.expunge(disk_id)?;

        // When we expunge a disk, we must also expunge any datasets on it, and
        // any zones that relied on those datasets.
        let num_datasets_expunged =
            self.datasets.expunge_all_on_zpool(&zpool_id);
        let num_zones_expunged = self.zones.expunge_all_on_zpool(&zpool_id);

        if !did_expunge_disk {
            // If we didn't expunge the disk, it was already expunged, so there
            // shouldn't have been any datasets or zones to expunge.
            debug_assert_eq!(num_datasets_expunged, 0);
            debug_assert_eq!(num_zones_expunged, 0);
        }

        Ok(DiskExpungeDetails {
            disk_id: *disk_id,
            did_expunge_disk,
            num_datasets_expunged,
            num_zones_expunged,
        })
    }

    pub fn decommission_disk(
        &mut self,
        disk_id: &PhysicalDiskUuid,
    ) -> Result<(), SledEditError> {
        // TODO: report decommissioning
        let _ = self.disks.decommission(disk_id)?;
        Ok(())
    }

    pub fn add_zone(
        &mut self,
        zone: BlueprintZoneConfig,
        rng: &mut SledPlannerRng,
    ) -> Result<(), SledEditError> {
        // Ensure we can construct the configs for the datasets for this zone.
        let datasets = ZoneDatasetConfigs::new(&self.disks, &zone)?;

        // This zone's underlay IP should have come from us (via
        // `alloc_underlay_ip()`), but in case it wasn't, ensure we don't hand
        // out this IP again later.
        self.underlay_ip_allocator.mark_as_allocated(zone.underlay_ip());

        // Actually add the zone and its datasets.
        self.zones.add_zone(zone)?;
        datasets.ensure_in_service(&mut self.datasets, rng);

        Ok(())
    }

    pub fn expunge_zone(
        &mut self,
        zone_id: &OmicronZoneUuid,
    ) -> Result<bool, SledEditError> {
        let (did_expunge, config) = self.zones.expunge(zone_id)?;

        // If we didn't actually expunge the zone in this edit, we don't
        // move on and expunge its datasets. This is to guard against
        // accidentally exposing a different zone's datasets (if that zone has
        // happens to have the same dataset kind as us and is running on the
        // same zpool as us, which is only possible if we were previously
        // expunged).
        //
        // This wouldn't be necessary if `config` tracked its dataset IDs
        // explicitly instead of only recording its zpool; once we fix that we
        // should be able to remove this check.
        if !did_expunge {
            return Ok(did_expunge);
        }

        {
            let dataset = config.filesystem_dataset();
            self.datasets.expunge(&dataset.pool().id(), dataset.kind())?;
        }
        if let Some(dataset) = config.zone_type.durable_dataset() {
            self.datasets
                .expunge(&dataset.dataset.pool_name.id(), &dataset.kind)?;
        }

        Ok(did_expunge)
    }

    pub fn mark_expunged_zone_ready_for_cleanup(
        &mut self,
        zone_id: &OmicronZoneUuid,
    ) -> Result<bool, SledEditError> {
        let did_mark_ready =
            self.zones.mark_expunged_zone_ready_for_cleanup(zone_id)?;
        Ok(did_mark_ready)
    }

    /// Set the image source for a zone, returning the old image source.
    pub fn set_zone_image_source(
        &mut self,
        zone_id: &OmicronZoneUuid,
        image_source: BlueprintZoneImageSource,
    ) -> Result<BlueprintZoneImageSource, SledEditError> {
        Ok(self.zones.set_zone_image_source(zone_id, image_source)?)
    }

    /// Set the upstream DNS servers on every zone on this sled that has
    /// them, returning the IDs of the zones that changed.
    pub fn set_upstream_dns_servers(
        &mut self,
        dns_servers: &[IpAddr],
        reason: BlueprintExpungedZoneAccessReason,
    ) -> Vec<OmicronZoneUuid> {
        self.zones.set_upstream_dns_servers(dns_servers, reason)
    }

    pub fn set_measurements(
        &mut self,
        measurements: BlueprintMeasurements,
    ) -> BlueprintMeasurements {
        self.measurements.set_measurements(measurements)
    }

    pub fn reset_to_parent_blueprint_measurements(
        &mut self,
    ) -> BlueprintMeasurements {
        self.measurements.reset_to_parent_blueprint_measurements()
    }

    /// Sets the desired host phase 2 contents for this sled.
    ///
    /// Returns the old host phase 2 contents.
    pub fn set_host_phase_2(
        &mut self,
        host_phase_2: BlueprintHostPhase2DesiredSlots,
    ) -> BlueprintHostPhase2DesiredSlots {
        self.host_phase_2.set_value(host_phase_2)
    }

    // Sets the desired host phase 2 contents for a specific slot on this sled.
    pub fn set_host_phase_2_slot(
        &mut self,
        slot: M2Slot,
        host_phase_2: BlueprintHostPhase2DesiredContents,
    ) {
        self.host_phase_2.set_slot(slot, host_phase_2);
    }

    /// Sets the desired wicket SSH auth setting on this sled.
    pub fn set_wicket_ssh_auth(
        &mut self,
        wicket_ssh_auth: WicketSshAuth,
    ) -> Result<(), SledEditError> {
        self.wicket_ssh_auth.set_value(wicket_ssh_auth).map_err(From::from)
    }

    /// Backwards compatibility / test helper: If we're given a blueprint that
    /// has zones but wasn't created via `SledEditor`, it might not have
    /// datasets for all its zones. This method backfills them.
    pub fn ensure_datasets_for_running_zones(
        &mut self,
        rng: &mut SledPlannerRng,
    ) -> Result<(), SledEditError> {
        for zone in self.zones.in_service_zones() {
            ZoneDatasetConfigs::new(&self.disks, zone)?
                .ensure_in_service(&mut self.datasets, rng);
        }
        Ok(())
    }

    /// Update a sled's mupdate override field based on the mupdate override
    /// provided by inventory.
    pub fn ensure_mupdate_override(
        &mut self,
        // inv_mupdate_override_info has a weird type (not Option<&T>, not &str)
        // because this is what `Result::as_ref` returns.
        inv_mupdate_override_info: Result<
            &Option<MupdateOverrideBootInventory>,
            &String,
        >,
        pending_mgs_update: Entry<'_, PendingMgsUpdate>,
        noop_sled_info: NoopConvertSledInfoMut<'_>,
    ) -> Result<EnsureMupdateOverrideAction, EnsureMupdateOverrideError> {
        match (inv_mupdate_override_info, *self.remove_mupdate_override.value())
        {
            (Ok(Some(inv_override)), Some(bp_override))
                if inv_override.mupdate_override_id == bp_override =>
            {
                // If the inventory and blueprint overrides are the same, the
                // sled agent hasn't yet removed the override. Nothing to do at
                // the moment.
                Ok(EnsureMupdateOverrideAction::NoAction {
                    mupdate_override_id: Some(bp_override),
                })
            }
            (Ok(Some(inv_override)), bp_override) => {
                // Inventory says there's an override in place, but the
                // blueprint doesn't (or has a different override in place).
                // This normally means that a MUPdate happened since we last
                // did blueprint planning.
                //
                // However, if the sled's inventory is stale or the sled has no
                // reconciled config, we can't trust the inventory's claim that
                // the override exists. Acting on stale inventory here would
                // rewind the mupdate/update state machine to an earlier point
                // and bump `target_release_minimum_generation` a second time.
                if let NoopConvertSledInfoMut::Ok(info) = &noop_sled_info {
                    use NoopConvertSledIneligibleReason::*;
                    let stale_reason = match &info.status {
                        NoopConvertSledStatus::Ineligible(InventoryStale {
                            parent_bp_gen,
                            inventory_gen,
                        }) => Some(
                            BpMupdateOverrideNotSetReason::InventoryStale {
                                parent_bp_gen: *parent_bp_gen,
                                inventory_gen: *inventory_gen,
                            },
                        ),
                        NoopConvertSledStatus::Ineligible(
                            NoLastReconciliation,
                        ) => Some(
                            BpMupdateOverrideNotSetReason::NoLastReconciliation,
                        ),

                        // ManifestError: the mupdate override is read from
                        // boot-partition info, which is independent of the
                        // zone manifest, so manifest errors don't invalidate
                        // us observing the override.
                        //
                        // MupdateOverride: the equal-id case is handled by
                        // the prior match arm above, so we're here because
                        // the inventory and blueprint override IDs differ;
                        // we want to swap in the new one.
                        //
                        // Eligible: the standard "MUPdate happened" path.
                        NoopConvertSledStatus::Ineligible(
                            ManifestError { .. } | MupdateOverride { .. },
                        )
                        | NoopConvertSledStatus::Eligible(_) => None,

                        // The remaining variants represent invariant
                        // violations:
                        //
                        // * NotInInventory: do_plan_mupdate_override skips
                        //   sleds missing from inventory before calling
                        //   ensure_mupdate_override, and
                        //   inv_mupdate_override_info was read from the same
                        //   inventory entry. Ok(Some(_)) implies the sled is
                        //   in inventory.
                        // * MupdateOverrideError: never constructed by
                        //   NoopConvertInfo::new; only assigned as a side
                        //   effect of the Err arm of this same method, and
                        //   this method runs at most once per sled per
                        //   planning round.
                        NoopConvertSledStatus::Ineligible(NotInInventory) => {
                            return Err(EnsureMupdateOverrideError::Planner(
                                anyhow!(
                                    "inventory reported a mupdate \
                                     override, but noop_sled_info \
                                     reports NotInInventory"
                                ),
                            ));
                        }
                        NoopConvertSledStatus::Ineligible(
                            MupdateOverrideError { .. },
                        ) => {
                            return Err(EnsureMupdateOverrideError::Planner(
                                anyhow!(
                                    "inventory reported a mupdate \
                                     override, but noop_sled_info \
                                     reports MupdateOverrideError"
                                ),
                            ));
                        }
                    };
                    if let Some(reason) = stale_reason {
                        return Ok(
                            EnsureMupdateOverrideAction::BpOverrideNotSet {
                                inv_override: inv_override.mupdate_override_id,
                                bp_override,
                                reason,
                            },
                        );
                    }
                }

                // Set the blueprint's remove_mupdate_override.
                self.set_remove_mupdate_override(Some(
                    inv_override.mupdate_override_id,
                ));
                // Also update the cached value inside `noop_sled_info`.
                if let NoopConvertSledInfoMut::Ok(mut info) = noop_sled_info {
                    use NoopConvertSledIneligibleReason::*;

                    match &mut info.status {
                        NoopConvertSledStatus::Ineligible(
                            MupdateOverride { mupdate_override_id, .. },
                        ) => {
                            *mupdate_override_id =
                                inv_override.mupdate_override_id;
                        }
                        NoopConvertSledStatus::Ineligible(_) => {
                            // Some other reason -- sled remains ineligible.
                        }
                        NoopConvertSledStatus::Eligible(eligible) => {
                            // Transition to Ineligible with the new override.
                            let zones = mem::take(&mut eligible.zones);
                            info.status = NoopConvertSledStatus::Ineligible(
                                MupdateOverride {
                                    mupdate_override_id: inv_override
                                        .mupdate_override_id,
                                    zones,
                                    host_phase_2: Box::new(
                                        eligible.host_phase_2.clone(),
                                    ),
                                    measurements: eligible.measurements.clone(),
                                },
                            );
                        }
                    }
                }

                // Set all zone image sources to InstallDataset. This is an
                // acknowledgement of the current state of the world.
                let zone_ids: Vec<_> = self
                    .in_service_zones()
                    .map(|zone| (zone.id, zone.kind()))
                    .collect();

                let mut zones = IdOrdMap::with_capacity(zone_ids.len());
                for (zone_id, kind) in zone_ids {
                    let old_image_source = self
                        .zones
                        .set_zone_image_source(
                            &zone_id,
                            BlueprintZoneImageSource::InstallDataset,
                        )
                        .map_err(SledEditError::from)?;
                    let item = EnsureMupdateOverrideUpdatedZone {
                        zone_id,
                        kind,
                        old_image_source,
                        new_image_source:
                            BlueprintZoneImageSource::InstallDataset,
                    };
                    zones.insert_unique(item).expect(
                        "self.zones is a BTreeMap so zone IDs are unique",
                    );
                }

                // Clear out the pending MGS update for this sled.
                let prev_mgs_update = match pending_mgs_update {
                    Entry::Vacant(_) => None,
                    Entry::Occupied(entry) => Some(Box::new(entry.remove())),
                };

                // Clear out the host phase 2 information for this sled as well.
                let prev_host_phase_2 = self.set_host_phase_2(
                    BlueprintHostPhase2DesiredSlots::current_contents(),
                );

                // By setting the install data set we are effectively overwriting
                // our measurement set. There is a certain level of 'just trust
                // me' to a mupdate so the assumption is that the binaries that
                // we are mupdating to will be correct as far as measurements
                // goes.
                //
                let prev_measurements = self
                    .set_measurements(BlueprintMeasurements::InstallDataset);

                Ok(EnsureMupdateOverrideAction::BpSetOverride {
                    inv_override: inv_override.mupdate_override_id,
                    prev_bp_override: bp_override,
                    zones,
                    prev_mgs_update,
                    prev_host_phase_2,
                    prev_measurements,
                })
            }
            (Ok(None), Some(bp_override)) => {
                // The blueprint says there's an override in place, but the
                // inventory doesn't. This means that the sled has removed its
                // override that was set in the above branch.
                use BpMupdateOverrideNotClearedReason::*;

                match noop_sled_info {
                    NoopConvertSledInfoMut::Ok(mut info) => match &mut info
                        .status
                    {
                        NoopConvertSledStatus::Ineligible(
                            NoopConvertSledIneligibleReason::MupdateOverride {
                                mupdate_override_id,
                                zones,
                                host_phase_2,
                                measurements,
                            },
                        ) => {
                            // Check that the mupdate override is the same as
                            // what's in the blueprint.
                            if *mupdate_override_id == bp_override {
                                // Clear the mupdate override field.
                                //
                                // The actual conversion process will happen
                                // later, during do_plan_noop_image_source.
                                self.set_remove_mupdate_override(None);
                                let zones =
                                    mem::replace(zones, IdOrdMap::new());
                                info.status = NoopConvertSledStatus::Eligible(
                                    NoopConvertSledEligible {
                                        zones,
                                        host_phase_2: *host_phase_2.clone(),
                                        measurements: measurements.clone(),
                                    },
                                );
                                Ok(EnsureMupdateOverrideAction::BpClearOverride {
                                    prev_bp_override: bp_override,
                                })
                            } else {
                                Err(
                                    SledEditError::NoopMupdateOverrideMismatch {
                                        noop_id: Some(*mupdate_override_id),
                                        blueprint_id: bp_override,
                                    }
                                    .into(),
                                )
                            }
                        }
                        NoopConvertSledStatus::Ineligible(reason) => Ok(
                            EnsureMupdateOverrideAction::BpOverrideNotCleared {
                                bp_override,
                                reason: NoopSledIneligible(reason.clone()),
                            },
                        ),
                        NoopConvertSledStatus::Eligible(_) => {
                            // If the override is set, then we should always be
                            // in the Ineligible state (handled above).
                            Err(SledEditError::NoopMupdateOverrideMismatch {
                                noop_id: None,
                                blueprint_id: bp_override,
                            }
                            .into())
                        }
                    },
                    NoopConvertSledInfoMut::GlobalIneligible(
                        NoopConvertGlobalIneligibleReason::NoTargetRelease,
                    ) => {
                        // It's fine to clear the override when there's no
                        // target release, even though noop conversions aren't
                        // possible.
                        self.set_remove_mupdate_override(None);
                        Ok(EnsureMupdateOverrideAction::BpClearOverride {
                            prev_bp_override: bp_override,
                        })
                    }
                }
            }
            (Ok(None), None) => {
                // No override in place, nothing to do.
                Ok(EnsureMupdateOverrideAction::NoAction {
                    mupdate_override_id: None,
                })
            }
            (Err(message), bp_override) => {
                // If there's an error obtaining mupdate override information:
                //
                // * Don't set zone image sources to InstallDataset, because
                //   Sled Agent *will* run zones out of the install dataset in
                //   case of an error, but will not run zones with an artifact
                //   source.
                // * Do clear host phase 2 and pending MGS updates to reflect
                //   the reality that Sled Agent will not run zones in this
                //   case.
                // * Reset measurements to whatever we had from before

                let prev_mgs_update = match pending_mgs_update {
                    Entry::Vacant(_) => None,
                    Entry::Occupied(entry) => Some(Box::new(entry.remove())),
                };

                let prev_host_phase_2 = self.set_host_phase_2(
                    BlueprintHostPhase2DesiredSlots::current_contents(),
                );

                let prev_measurements =
                    self.reset_to_parent_blueprint_measurements();

                // Also update the cached value inside `noop_sled_info`.
                if let NoopConvertSledInfoMut::Ok(mut info) = noop_sled_info {
                    info.status = NoopConvertSledStatus::Ineligible(
                        NoopConvertSledIneligibleReason::MupdateOverrideError {
                            message: message.clone(),
                        },
                    );
                }

                Ok(EnsureMupdateOverrideAction::GetOverrideError {
                    message: message.clone(),
                    bp_override,
                    prev_mgs_update,
                    prev_host_phase_2,
                    prev_measurements,
                })
            }
        }
    }

    /// Set remove-mupdate-override configuration for this sled.
    pub fn set_remove_mupdate_override(
        &mut self,
        remove_mupdate_override: Option<MupdateOverrideUuid>,
    ) {
        self.remove_mupdate_override.set_value(remove_mupdate_override);
    }

    /// Sets this sled's update disposition kind.
    pub fn set_update_disposition_kind(
        &mut self,
        kind: BlueprintSledUpdateDispositionKind,
    ) {
        self.update_disposition_kind.set_value(kind);
    }

    /// Debug method to force a sled agent generation number to be bumped, even
    /// if there are no changes to the sled.
    ///
    /// Do not use in production. Instead, update the logic that decides if the
    /// generation number should be bumped.
    pub fn debug_force_generation_bump(&mut self) {
        self.debug_force_generation_bump = true;
    }
}

#[derive(Debug)]
struct ZoneDatasetConfigs {
    filesystem: PartialDatasetConfig,
    durable: Option<PartialDatasetConfig>,
}

impl ZoneDatasetConfigs {
    fn new(
        disks: &DisksEditor,
        zone: &BlueprintZoneConfig,
    ) -> Result<Self, SledEditError> {
        let filesystem_dataset =
            PartialDatasetConfig::for_transient_zone(zone.filesystem_dataset());
        let durable_dataset = zone.zone_type.durable_dataset().map(|dataset| {
            // `dataset` records include an optional socket address, which is
            // only applicable for durable datasets backing crucible. This this
            // is a little fishy and might go away with
            // https://github.com/oxidecomputer/omicron/issues/6998.
            let address = match &zone.zone_type {
                BlueprintZoneType::Crucible(
                    blueprint_zone_type::Crucible { address, .. },
                ) => Some(*address),
                _ => None,
            };
            PartialDatasetConfig::for_durable_zone(
                dataset.dataset.pool_name,
                dataset.kind,
                address,
            )
        });

        // Ensure that if this zone has both kinds of datasets, they reside on
        // the same zpool.
        if let Some(dur) = &durable_dataset {
            if filesystem_dataset.zpool() != dur.zpool() {
                return Err(SledEditError::ZoneInvalidZpoolCombination {
                    zone_id: zone.id,
                    fs_zpool: *filesystem_dataset.zpool(),
                    dur_zpool: *dur.zpool(),
                });
            }
        }

        // Ensure that we have a matching disk (i.e., a zone can't be added if
        // it has a dataset on a zpool that we don't have)
        if !disks.contains_zpool(&filesystem_dataset.zpool().id()) {
            return Err(SledEditError::ZoneOnNonexistentZpool {
                zone_id: zone.id,
                zpool: *filesystem_dataset.zpool(),
            });
        }

        Ok(Self { filesystem: filesystem_dataset, durable: durable_dataset })
    }

    fn ensure_in_service(
        self,
        datasets: &mut DatasetsEditor,
        rng: &mut SledPlannerRng,
    ) {
        datasets.ensure_in_service(self.filesystem, rng);
        if let Some(dataset) = self.durable {
            datasets.ensure_in_service(dataset, rng);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_types::deployment::ReconfiguratorDisruptionPolicy;
    use std::net::Ipv6Addr;

    fn new_active_editor() -> SledEditor {
        SledEditor::for_new_active(
            Ipv6Subnet::new(Ipv6Addr::LOCALHOST),
            WicketSshAuth::initial(),
        )
    }

    const EVACUATING: BlueprintSledUpdateDispositionKind =
        BlueprintSledUpdateDispositionKind::Evacuating {
            policy: ReconfiguratorDisruptionPolicy::MigrateOrTerminate,
        };

    #[test]
    fn update_disposition_kind_is_a_scalar_edit() {
        // No edits: the disposition passes through untouched at generation 1.
        let edited = new_active_editor().finalize();
        assert_eq!(
            edited.config.update_disposition,
            BlueprintSledUpdateDisposition::initial(),
        );
        assert!(!edited.scalar_edits.update_disposition);

        // Setting the kind several times bumps the generation exactly once.
        let mut editor = new_active_editor();
        editor.set_update_disposition_kind(EVACUATING);
        editor.set_update_disposition_kind(
            BlueprintSledUpdateDispositionKind::Available,
        );
        editor.set_update_disposition_kind(EVACUATING);
        let edited = editor.finalize();
        assert_eq!(edited.config.update_disposition.kind, EVACUATING);
        assert_eq!(
            edited.config.update_disposition.generation,
            UpdateDispositionGeneration::new().next(),
            "generation bumped exactly once despite three `set` calls",
        );
        assert!(edited.scalar_edits.update_disposition);
        assert_eq!(
            edited.config.sled_agent_generation,
            SledConfigGeneration::new().next(),
            "sled_agent_generation also bumped exactly once",
        );

        // Setting the kind and then back to the incoming value is a no-op: the
        // generation is not bumped.
        let mut editor = new_active_editor();
        editor.set_update_disposition_kind(EVACUATING);
        editor.set_update_disposition_kind(
            BlueprintSledUpdateDispositionKind::Available,
        );
        let edited = editor.finalize();
        assert_eq!(
            edited.config.update_disposition,
            BlueprintSledUpdateDisposition::initial(),
            "edits that cancel out leave the disposition unchanged",
        );
        assert!(!edited.scalar_edits.update_disposition);
        assert_eq!(
            edited.config.sled_agent_generation,
            SledConfigGeneration::new(),
            "sled_agent_generation was not bumped - no visible change",
        );
    }

    #[test]
    fn wicket_ssh_auth_is_a_scalar_edit() {
        use omicron_generation_kinds::WicketSshAuthGeneration;
        use sled_agent_types::inventory::WicketSshAuthKind;
        use std::collections::BTreeSet;

        let new_auth = WicketSshAuth {
            generation: WicketSshAuthGeneration::new().next(),
            kind: WicketSshAuthKind::PublicKeys {
                authorized_keys: BTreeSet::from(
                    ["fake public key".to_string()],
                ),
                allow_support_keys: false,
            },
        };

        // No edits: the setting passes through untouched.
        let edited = new_active_editor().finalize();
        assert_eq!(edited.config.wicket_ssh_auth, WicketSshAuth::initial());
        assert!(!edited.scalar_edits.wicket_ssh_auth);
        assert_eq!(
            edited.config.sled_agent_generation,
            SledConfigGeneration::new(),
        );

        // Setting a newer value (even repeatedly) is an edit that bumps the
        // sled-agent generation exactly once.
        let mut editor = new_active_editor();
        editor.set_wicket_ssh_auth(new_auth.clone()).expect("set new auth");
        editor.set_wicket_ssh_auth(new_auth.clone()).expect("set new auth");
        let edited = editor.finalize();
        assert_eq!(edited.config.wicket_ssh_auth, new_auth);
        assert!(edited.scalar_edits.wicket_ssh_auth);
        assert!(edited.scalar_edits.has_edits());
        assert_eq!(
            edited.config.sled_agent_generation,
            SledConfigGeneration::new().next(),
            "sled_agent_generation bumped exactly once",
        );

        // Setting the value the sled already has is a no-op.
        let mut editor = new_active_editor();
        editor
            .set_wicket_ssh_auth(WicketSshAuth::initial())
            .expect("set unchanged auth");
        let edited = editor.finalize();
        assert_eq!(edited.config.wicket_ssh_auth, WicketSshAuth::initial());
        assert!(!edited.scalar_edits.wicket_ssh_auth);
        assert_eq!(
            edited.config.sled_agent_generation,
            SledConfigGeneration::new(),
            "sled_agent_generation was not bumped - no visible change",
        );

        // A new sled created with a non-initial setting starts out with that
        // setting, and that doesn't count as an edit.
        let editor = SledEditor::for_new_active(
            Ipv6Subnet::new(Ipv6Addr::LOCALHOST),
            new_auth.clone(),
        );
        let edited = editor.finalize();
        assert_eq!(edited.config.wicket_ssh_auth, new_auth);
        assert!(!edited.scalar_edits.wicket_ssh_auth);
        assert_eq!(
            edited.config.sled_agent_generation,
            SledConfigGeneration::new(),
        );

        // Invalid changes are rejected and leave the setting untouched.
        let mut editor = SledEditor::for_new_active(
            Ipv6Subnet::new(Ipv6Addr::LOCALHOST),
            new_auth.clone(),
        );
        let err = editor
            .set_wicket_ssh_auth(WicketSshAuth::initial())
            .expect_err("older generation should be rejected");
        assert!(
            matches!(
                err,
                SledEditError::EditWicketSshAuth(
                    WicketSshAuthEditError::OlderGeneration { .. }
                )
            ),
            "unexpected error: {err:?}",
        );
        let edited = editor.finalize();
        assert_eq!(edited.config.wicket_ssh_auth, new_auth);
        assert!(!edited.scalar_edits.wicket_ssh_auth);
    }
}
