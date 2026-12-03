// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Logic for computing the virtual hardware platform to expose to an instance
//! given Nexus's records of its configuration.
//!
//! A VM's "virtual hardware platform" describes a set of virtual hardware
//! components to expose to a virtual guest and how those components are
//! configured. The code in this module is responsible for taking database
//! records describing an instance, its properties, and its attached peripherals
//! (e.g. disks and NICs) and constructing an "instance specification" that
//! sled-agent can use to initialize a Propolis VM that exposes the necessary
//! components.
//!
//! For more background on virtual platforms, see [RFD
//! 505](https://505.rfd.oxide.computer/).
//!
//! # Component identification
//!
//! Propolis VM specifications contain a "mainboard" that describes a VM's CPUs,
//! memory, and chipset and a "components" map that describes all of the VM's
//! attached virtual peripherals. Some peripherals are split into "device" and
//! "backend" components: the device tells Propolis what hardware to emulate for
//! the guest, and the backend describes what host resources (e.g. host VNICs)
//! and Oxide services (e.g. Crucible servers) the device should use to provide
//! its abstractions.
//!
//! Each component in a VM spec has a name, which is also its key in the
//! component map. Generally speaking, Propolis does not care how its clients
//! name components, but it does require that callers identify those components
//! by name in API calls that refer to a specific component. To make this as
//! easy as possible for the rest of Nexus, this module names components as
//! follows:
//!
//! - If a component corresponds to a specific control plane object (i.e.
//!   something like a disk or a NIC that has its own database record and a
//!   corresponding unique identifier):
//!   - If the component requires both a device and a backend, the *backend*
//!     uses the object's ID as a name, and the device uses a module-generated
//!     name.
//!   - If the component is unitary (i.e. it only has one component entry in the
//!     instance spec), this module uses the object ID as its name.
//! - "Default" components that don't correspond to control plane objects, such
//!   as a VM's serial ports, are named using the constants in the
//!   [`component_names`] module.
//!
//! Using component IDs as backend names makes it easy for other parts of Nexus
//! to know what ID to use to refer to a particular Propolis component: changes
//! to Crucible configuration use the disk ID; changes to a host VNIC name use
//! the relevant network interface ID; and so on. Device frontend configuration
//! changes are much less common and so are less important to optimize for.
//!
//! ## Live migration
//!
//! When a VM migrates, the source Propolis passes the VM's specification
//! directly to the target Propolis. For the most part, this allows Nexus to
//! avoid having to re-create a running VM's configuration in order to migrate
//! it. The exceptions are, once again, component backends: Nexus and sled-agent
//! may need to change how backends are configured when they migrate from one
//! sled to another. To facilitate this, Propolis's migration-request API allows
//! the caller to pass a list of "replacement" components that the target should
//! substitute into the specification it receives from the source. Substitutions
//! are done by component name, so this module must make sure to use a
//! consistent naming scheme for any components that might be replaced during a
//! migration. Since (at this writing) the only substitutable components are
//! backends, this is easily done by using component IDs as backend names, as
//! described above.

// CPU platforms are broken out only because they're wordy.
mod cpu_platform;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;

use crate::app::instance::InstanceRegisterReason;
use crate::cidata::InstanceCiData;

use super::LOCAL_STORAGE_WORKERS;
use crate::db::datastore::Disk;
use nexus_db_queries::db;
use omicron_common::api::external::Error;
use sled_agent_client::types::VirtioSocket;
use sled_agent_client::types::{
    BlobStorageBackend, Board, BootOrderEntry, BootSettings, Chipset,
    Component, Cpuid, CpuidVendor, CrucibleStorageBackend, FileStorageBackend,
    I440Fx, InstanceSpec, NvmeDisk, PciPath, QemuPvpanic, SerialPort,
    SerialPortNumber, SpecKey, VirtioDisk, VirtioNetworkBackend, VirtioNic,
    VmmSpec,
};
use sled_agent_types::inventory::NetworkInterface;
use uuid::Uuid;

/// Default `guest_cid` for a propolis guest.
const VSOCK_GUEST_CID: u64 = 16;

/// Constants and functions used to assign names to assorted VM components.
mod component_names {
    pub(super) const COM1: &'static str = "com1";
    pub(super) const COM2: &'static str = "com2";
    pub(super) const COM3: &'static str = "com3";
    pub(super) const COM4: &'static str = "com4";
    pub(super) const PVPANIC: &'static str = "pvpanic";
    pub(super) const BOOT_SETTINGS: &'static str = "boot-settings";
    pub(super) const CLOUD_INIT_DEVICE: &'static str = "cloud-init-dev";
    pub(super) const CLOUD_INIT_BACKEND: &'static str = "cloud-init-backend";
    pub(super) const VSOCK: &'static str = "vsock";

    /// Given an object ID, derives a name for the "device" half of the
    /// device/backend component pair that describes that object.
    pub(super) fn device_name_from_id(id: &uuid::Uuid) -> String {
        format!("{id}:device")
    }
}

enum PciDeviceKind {
    Disk,
    Nic,
    CloudInitDisk,
    Vsock,
}

impl std::fmt::Display for PciDeviceKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::Disk => "disk",
                Self::Nic => "network interface",
                Self::CloudInitDisk => "cloud-init data disk",
                Self::Vsock => "vsock",
            }
        )
    }
}

/// Computes the PCI attachment point for a device of the given `kind` which
/// carries the supplied `logical_slot` in its database record.
///
/// WARNING: Guests may write their virtual devices' PCI addresses to persistent
/// storage and expect that those devices will always appear in the same places
/// when the system is stopped and restarted. Changing these mappings for
/// existing instances may break them!
fn slot_to_pci_bdf(
    logical_slot: u8,
    kind: PciDeviceKind,
) -> Result<PciPath, Error> {
    // Use the mappings Propolis used when it was responsible for converting
    // slot numbers to device numbers: NICs get device numbers 8 through 15,
    // disks get 16 through 23, cloud-init disk is device 24, and the vsock
    // device is 25:
    //
    // 0               1
    // 0123456789ABCDEF0123456789ABCDEF
    //         NNNNNNNNDDDDDDDDCVDDDD
    //                           ^^^^
    //
    // The additional disks at the end (marked with ^) were added to support up
    // to 12 disks.  Adding to the end of the range won't break existing
    // instances: if disks were added to the beginning of the range, then guests
    // (like Linux) would number the devices in a different order.
    let device = match kind {
        PciDeviceKind::Nic if logical_slot < 8 => logical_slot + 0x8,
        PciDeviceKind::Disk if logical_slot < 8 => logical_slot + 0x10,
        PciDeviceKind::CloudInitDisk if logical_slot == 0 => 0x18,
        PciDeviceKind::Disk if (8..12).contains(&logical_slot) => {
            (logical_slot - 8) + 0x1A
        }
        // NB: This will eventually become our first multi function device, but
        // for now it will be the only device at this device num
        PciDeviceKind::Vsock if logical_slot == 0 => 0x19,
        _ => {
            return Err(Error::invalid_value(
                format!("{kind} with slot {logical_slot}"),
                "slot number out of range for device",
            ));
        }
    };

    Ok(PciPath { bus: 0, device, function: 0 })
}

/// Generates a 20-byte NVMe device serial number from the bytes in a string
/// slice and pads the remaining bytes with zeroes. If the supplied slice is
/// more than 20 bytes, it is truncated.
///
/// NOTE: Zero-padding serial numbers is non-compliant behavior per version 1.2
/// of the NVMe spec (June 5, 2016), section 1.5. It is provided here for
/// compatibility with prior versions of Propolis that produced zero-padded
/// serial numbers from control plane-supplied disk names. Preserving
/// compatibility here is important because some guests may read an NVMe disk's
/// serial number to produce a logical "disk ID" that those guests (and their
/// users) may assume will remain stable for the lifetime of the disk.
pub fn zero_padded_nvme_serial_from_str(s: &str) -> [u8; 20] {
    let mut sn = [0u8; 20];

    let bytes_from_slice = sn.len().min(s.len());
    sn[..bytes_from_slice].copy_from_slice(&s.as_bytes()[..bytes_from_slice]);
    sn
}

/// Describes a Crucible-backed or file-backed disk that should be added to an
/// instance specification.
pub struct DiskComponents {
    device_name: String,
    device: Component,
    backend: Component,
}

/// Stores a mapping from Nexus disk IDs to disk component descriptors. This
/// allows the platform construction process to quickly determine the *device
/// name* for a disk with a given ID so that that name can be inserted into the
/// instance spec's boot settings.
struct DisksById(BTreeMap<Uuid, DiskComponents>);

struct DisksByIdBuilder {
    map: BTreeMap<Uuid, DiskComponents>,
    slot_usage: BTreeSet<u8>,
}

impl DisksByIdBuilder {
    fn new() -> Self {
        Self { map: BTreeMap::new(), slot_usage: BTreeSet::new() }
    }

    fn add_nvme_disk(
        &mut self,
        disk: &Disk,
        backend: Component,
    ) -> Result<(), Error> {
        let slot = disk.slot().ok_or(Error::internal_error(&format!(
            "disk {} is attached but has no PCI slot assignment",
            disk.id()
        )))?;

        if self.slot_usage.contains(&slot) {
            return Err(Error::internal_error(&format!(
                "disk PCI slot {slot} used more than once, cannot attach {}",
                disk.id(),
            )));
        }

        self.slot_usage.insert(slot);

        let pci_path = slot_to_pci_bdf(slot, PciDeviceKind::Disk)?;

        // Generally we report that storage devices have volatile write cache
        // semantics. This is a conservative default that matches most system
        // behaviors. Crucible fast-acks writes and requires flushes to persist
        // writes to non-volatile storage, and - theoretically - file-backed
        // disks could be *any file* which may include normal POSIX "you must
        // fdatasync() for writes to not be lost" semantics.
        //
        // This being anything other than "true" must be carefully considered;
        // incorrectly claiming there is no write cache while the backing
        // storage has volatile write cache semantics risks guest data loss in
        // the event of power loss or crashes.
        //
        // On the other hand, when we can avoid claiming volatile write cache
        // semantics, guest OSes know to not send spurious flushes. This can
        // have important performance consequences from avoided VM exits,
        // Propolis syscalls, interrupts, etc.
        let volatile_write_cache = match &backend {
            // We match on all fields so that if FileStorageBackend changes,
            // those changes must consider if volatile-write-cache semantics are
            // correctly captured here.
            Component::FileStorageBackend(FileStorageBackend {
                path,
                readonly: _,
                block_size: _,
                workers: _,
            }) => {
                // In the product, for the forseeable future, local storage raw
                // zvols are on enterprise U.2s which do not report volatile
                // write caches. "/rdsk/" here refers to the character device
                // for that raw volume with unbuffered semantics (versus
                // `/dsk/`, the block device, which can buffer writes when not
                // opened O_DIRECT - see spec_write(), vpm_data_copy(), and
                // vpm_sync_pages()).
                //
                // XXX: In development and non-product environments where
                // storage may be commodity M.2s or worse, this can claim "no
                // VWC semantics" when the underlying storage actually does.
                // This could be improved. See Omicron#10933.
                let vwc_semantics = !path.starts_with("/dev/zvol/rdsk/");

                vwc_semantics
            }
            _ => true,
        };

        let device = Component::NvmeDisk(NvmeDisk {
            backend_id: SpecKey::Uuid(disk.id()),
            pci_path,
            serial_number: zero_padded_nvme_serial_from_str(
                disk.name().as_str(),
            ),
            has_write_cache: volatile_write_cache,
        });

        let device_name = component_names::device_name_from_id(&disk.id());

        let components = DiskComponents { device, device_name, backend };

        if self.map.insert(disk.id(), components).is_some() {
            return Err(Error::internal_error(&format!(
                "instance has multiple attached disks with ID {}",
                disk.id()
            )));
        }

        Ok(())
    }

    fn add_crucible_disk(
        &mut self,
        disk: &Disk,
        volume: &db::model::Volume,
    ) -> Result<(), Error> {
        let backend =
            Component::CrucibleStorageBackend(CrucibleStorageBackend {
                readonly: disk.is_read_only(),
                request_json: volume.data().to_owned(),
            });

        self.add_nvme_disk(disk, backend)
    }

    fn add_local_disk(
        &mut self,
        disk: &Disk,
        path: String,
    ) -> Result<(), Error> {
        let backend = Component::FileStorageBackend(FileStorageBackend {
            path,
            // Presently, this will always be false for local storage disks, but
            // we may as well ask the disk rather than hard-coding it...
            readonly: disk.is_read_only(),
            block_size: disk.block_size().to_bytes(),
            workers: Some(LOCAL_STORAGE_WORKERS),
        });

        self.add_nvme_disk(disk, backend)
    }
}

impl From<DisksByIdBuilder> for DisksById {
    fn from(v: DisksByIdBuilder) -> DisksById {
        DisksById(v.map)
    }
}

/// A list of named components to add to an instance's spec.
//
// This is a HashMap so that it can be moved directly into a sled-agent instance
// spec (Progenitor generates HashMaps when it needs a map type).
struct Components(HashMap<String, Component>);

impl Default for Components {
    /// Adds the default set of VM components that are expected to exist for all
    /// Oxide VMs (serial ports attached to COM1-COM4 and a paravirtualized
    /// panic device).
    fn default() -> Self {
        let map = [
            (
                component_names::COM1,
                Component::SerialPort(SerialPort {
                    num: SerialPortNumber::Com1,
                }),
            ),
            (
                component_names::COM2,
                Component::SerialPort(SerialPort {
                    num: SerialPortNumber::Com2,
                }),
            ),
            (
                component_names::COM3,
                Component::SerialPort(SerialPort {
                    num: SerialPortNumber::Com3,
                }),
            ),
            (
                component_names::COM4,
                Component::SerialPort(SerialPort {
                    num: SerialPortNumber::Com4,
                }),
            ),
            (
                component_names::PVPANIC,
                Component::QemuPvpanic(QemuPvpanic { enable_isa: true }),
            ),
            (
                component_names::VSOCK,
                Component::VirtioSocket(VirtioSocket {
                    guest_cid: VSOCK_GUEST_CID,
                    pci_path: slot_to_pci_bdf(0, PciDeviceKind::Vsock)
                        .expect("vsock bdf (0, 25, 0)"),
                }),
            ),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();

        Self(map)
    }
}

impl Components {
    /// Adds a named component to this component list. Returns a 500 error if
    /// the component name was already present in the list.
    fn add(&mut self, key: String, component: Component) -> Result<(), Error> {
        use std::collections::hash_map::Entry;

        // Component names are an implementation detail internal to this module,
        // so they should always be unique.
        match self.0.entry(key) {
            Entry::Occupied(occupied_entry) => {
                Err(Error::internal_error(&format!(
                    "duplicate instance spec component key: {}",
                    occupied_entry.key()
                )))
            }
            Entry::Vacant(vacant_entry) => {
                vacant_entry.insert(component);
                Ok(())
            }
        }
    }

    /// Adds the set of disks in the supplied disk list to this component
    /// list.
    fn add_disks(&mut self, disks: DisksById) -> Result<(), Error> {
        // This operation will add a device and a backend for every disk in the
        // input set.
        self.0.reserve(disks.0.len() * 2);

        for (id, disk_components) in disks.0.into_iter() {
            let DiskComponents { device_name, device, backend } =
                disk_components;

            self.add(device_name, device)?;
            self.add(id.to_string(), backend)?;
        }

        Ok(())
    }

    /// Adds the supplied set of NICs to this component manifest.
    fn add_nics(&mut self, nics: &[NetworkInterface]) -> Result<(), Error> {
        // This operation will add a device and a backend for every NIC in the
        // input slice.
        self.0.reserve(nics.len() * 2);
        for nic in nics.iter() {
            let device_name = component_names::device_name_from_id(&nic.id);
            let device = Component::VirtioNic(VirtioNic {
                backend_id: SpecKey::Uuid(nic.id),
                interface_id: nic.id,
                pci_path: slot_to_pci_bdf(nic.slot, PciDeviceKind::Nic)?,
            });

            // Sled-agent creates OPTE ports during instance startup using its
            // per-sled port allocator, so it needs to (and will) fill in the
            // correct port name once one is assigned.
            let backend =
                Component::VirtioNetworkBackend(VirtioNetworkBackend {
                    vnic_name: "".to_string(),
                });

            // N.B. It's crucial to use the NIC ID as the backend name here so
            // that sled-agent can correlate this component entry with the OPTE
            // port it created for the guest network interface with this ID.
            self.add(nic.id.to_string(), backend)?;
            self.add(device_name, device)?;
        }

        Ok(())
    }

    /// Adds a cloud-init disk to this component manifest. The disk will expose
    /// the supplied `ssh_keys` to the guest.
    fn add_cloud_init(
        &mut self,
        instance: &db::model::Instance,
        ssh_keys: &[db::model::SshKey],
    ) -> Result<(), Error> {
        let keys: Vec<String> =
            ssh_keys.iter().map(|k| k.public_key.clone()).collect();
        let base64 = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            instance.generate_cidata(&keys)?,
        );

        let device = Component::VirtioDisk(VirtioDisk {
            backend_id: SpecKey::Name(
                component_names::CLOUD_INIT_BACKEND.to_string(),
            ),
            pci_path: slot_to_pci_bdf(0, PciDeviceKind::CloudInitDisk)
                .expect("slot 0 is always valid for cloud-init disks"),
        });

        let backend = Component::BlobStorageBackend(BlobStorageBackend {
            base64,
            readonly: true,
        });

        self.add(component_names::CLOUD_INIT_DEVICE.to_string(), device)?;
        self.add(component_names::CLOUD_INIT_BACKEND.to_string(), backend)?;

        Ok(())
    }
}

impl super::Nexus {
    /// Generates a Propolis VM specificaation from the supplied database
    /// records.
    pub(crate) async fn generate_vmm_spec(
        &self,
        reason: &InstanceRegisterReason,
        instance: &db::model::Instance,
        vmm: &db::model::Vmm,
        disks: &[db::datastore::Disk],
        nics: &[NetworkInterface],
        ssh_keys: &[db::model::SshKey],
    ) -> Result<VmmSpec, Error> {
        let cpus = instance.ncpus.0.0;
        // TODO: we should be able to pass the u16 directly to Propolis, but
        // we'll need to adjust propolis-server's Board for the wider cpu count.
        let cpus_u8 = u8::try_from(cpus).map_err(|c| {
            Error::invalid_value(
                c.to_string(),
                "failed to convert instance CPU count to a u8",
            )
        })?;

        let mut builder = DisksByIdBuilder::new();

        for disk in disks {
            match &disk {
                db::datastore::Disk::Crucible(crucible_disk) => {
                    // Get the volume information needed to fill in the disks'
                    // backends' volume construction requests. Calling
                    // `volume_checkout` bumps the volumes' generation numbers.

                    use db::datastore::VolumeCheckoutReason;

                    let volume = self
                        .db_datastore
                        .volume_checkout(
                            crucible_disk.volume_id(),
                            match reason {
                                InstanceRegisterReason::Start { vmm_id } => {
                                    VolumeCheckoutReason::InstanceStart {
                                        vmm_id: *vmm_id,
                                    }
                                }
                                InstanceRegisterReason::Migrate {
                                    vmm_id,
                                    target_vmm_id,
                                } => VolumeCheckoutReason::InstanceMigrate {
                                    vmm_id: *vmm_id,
                                    target_vmm_id: *target_vmm_id,
                                },
                            },
                        )
                        .await?;

                    builder.add_crucible_disk(disk, &volume)?;
                }

                db::datastore::Disk::LocalStorage(local_storage_disk) => {
                    builder.add_local_disk(
                        disk,
                        // Use the delegated zvol as the target for the file
                        // backed disk
                        local_storage_disk.zvol_path()?,
                    )?;
                }
            }
        }

        let disks: DisksById = builder.into();
        let mut components = Components::default();

        // Add the instance's boot settings. Propolis expects boot order entries
        // that specify disks to refer to the *device* components of those
        // disks, not the backend components, so use the disk map to get this
        // module's selected device name for the appropriate disk.
        if let Some(boot_disk_id) = instance.boot_disk_id {
            if let Some(disk) = disks.0.get(&boot_disk_id) {
                let entry = BootOrderEntry {
                    id: SpecKey::Name(disk.device_name.clone()),
                };

                components.add(
                    component_names::BOOT_SETTINGS.to_owned(),
                    Component::BootSettings(BootSettings {
                        order: vec![entry],
                    }),
                )?;
            } else {
                return Err(Error::internal_error(&format!(
                    "instance's boot disk {boot_disk_id} is not attached"
                )));
            }
        }

        components.add_disks(disks)?;
        components.add_nics(nics)?;
        components.add_cloud_init(instance, ssh_keys)?;

        let cpuid = cpuid_from_vmm_cpu_platform(vmm.cpu_platform, cpus)
            .map_err(|e| {
                let message = format!(
                    "failed to instantiate CPU platform {}",
                    vmm.cpu_platform
                );
                Error::invalid_value(e.to_string(), message)
            })?;

        let spec = InstanceSpec {
            board: Board {
                chipset: Chipset::I440Fx(I440Fx { enable_pcie: false }),
                cpuid,
                cpus: cpus_u8,
                guest_hv_interface: None,
                memory_mb: instance.memory.to_whole_mebibytes(),
            },
            components: components.0,
            smbios: None,
        };

        Ok(VmmSpec(spec))
    }
}

/// Yields the CPUID configuration to use for a VMM that specifies the supplied
/// CPU `platform`.
//
// This is a free function (and not an `Into` impl on `VmmCpuPlatform`) to keep
// all of the gnarly CPUID details out of the DB model crate, which defines that
// type.
//
// While this function is `Result`y, it's generally a sign of a bug elsewhere in
// Nexus if functions here return an error. One example is that until
// https://github.com/oxidecomputer/omicron/issues/11933 is fixed and vCPU
// counts are known to be nonzero, turin_v3 could be made to error with a
// zero-CPU instance.
fn cpuid_from_vmm_cpu_platform(
    platform: db::model::VmmCpuPlatform,
    ncpu: u16,
) -> Result<Option<Cpuid>, cpu_platform::CpuPlatformError> {
    let cpuid = match platform {
        db::model::VmmCpuPlatform::SledDefault => return Ok(None),
        db::model::VmmCpuPlatform::AmdMilan => Cpuid {
            entries: cpu_platform::dump_to_cpuid_entries(
                cpu_platform::milan_rfd314(),
            ),
            vendor: CpuidVendor::Amd,
        },
        db::model::VmmCpuPlatform::AmdTurin => Cpuid {
            entries: cpu_platform::dump_to_cpuid_entries(
                cpu_platform::turin_v1(),
            ),
            vendor: CpuidVendor::Amd,
        },
        db::model::VmmCpuPlatform::AmdTurinV2 => Cpuid {
            entries: cpu_platform::dump_to_cpuid_entries(
                cpu_platform::turin_v2(ncpu)?,
            ),
            vendor: CpuidVendor::Amd,
        },
        db::model::VmmCpuPlatform::AmdTurinV3 => Cpuid {
            entries: cpu_platform::dump_to_cpuid_entries(
                cpu_platform::turin_v3(ncpu)?,
            ),
            vendor: CpuidVendor::Amd,
        },
    };

    Ok(Some(cpuid))
}
