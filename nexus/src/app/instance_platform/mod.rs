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
//! For more background on virtual platforms, see RFDs
//! [505](https://505.rfd.oxide.computer/) and
//! [561](https://561.rfd.oxide.computer/).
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
//!   `component_names` module of each of the virtual platform versions.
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
//! are done by component name, so the platforms defined under this module must
//! make sure to use a consistent naming scheme for any components that might be
//! replaced during a migration. Since (at this writing) the only substitutable
//! components are backends, this is easily done by using component IDs as
//! backend names, as described above.

// CPU platforms are broken out because they're wordy, and more importantly a
// semi-independent configuration from virtual platforms.
mod cpu_platform;

mod versions;

use crate::app::instance::InstanceRegisterReason;
use nexus_db_model::{
    InstanceVirtualPlatform, VmmCpuPlatform, VmmVirtualPlatform,
};

use nexus_db_queries::db;
use omicron_common::api::external::Error;
use sled_agent_client::types::{Cpuid, CpuidVendor, VmmSpec};
use sled_agent_types::inventory::NetworkInterface;

// Without x2APIC, processor APIC IDs are at most 0xFE. That would allow up to
// 255 vCPUs, but we limit to 254 on the assumption of SMT and wanting even
// cores.
const MAX_CPUS_NO_X2APIC: u16 = 254;
// The actual "maximum" with x2APIC is probably around 4096 before exploring
// potentially-unimplemented parts of Propolis CPUID specialization. In
// practice, we should test configurations as we raise this, so limit to what
// Nexus would allow.
const MAX_CPUS_X2APIC: u16 = crate::app::MAX_VCPU_PER_INSTANCE;

#[derive(Debug, Copy, Clone, PartialEq)]
pub struct PlatformDefinition {
    virtual_platform: VmmVirtualPlatform,
    cpu_platform: Option<VmmCpuPlatform>,
}

/// A description of some inability to instantiate a virtual platform due to
/// some aspect of an instance's configuration.
///
/// See `InstantiationError::into_api_error` as the most likely way this error
/// is consumed (that is, turned into something suitable for an API response.
#[derive(Debug, Clone)]
pub enum InstantiationError {
    VirtualPlatform {
        platform: VmmVirtualPlatform,
        field: &'static str,
        what: String,
    },
    CpuPlatform {
        platform: Option<VmmCpuPlatform>,
        field: &'static str,
        what: String,
    },
}

impl InstantiationError {
    pub fn into_api_error(
        self,
        user_virtual_platform: InstanceVirtualPlatform,
    ) -> Error {
        match self {
            InstantiationError::VirtualPlatform { platform, field, what } => {
                // If the user platform specifies exactly what the VMM platform
                // must be, the error condition is a little simpler.
                let user_vmm_platforms_match =
                    InstanceVirtualPlatform::from(platform)
                        == user_virtual_platform;
                let virtual_platform_desc = if user_vmm_platforms_match {
                    platform.name().to_string()
                } else {
                    format!(
                        "{} (currently: {})",
                        user_virtual_platform.name(),
                        platform.name()
                    )
                };

                Error::invalid_value(
                    field,
                    format!(
                        "virtual platform {} does not support {}",
                        virtual_platform_desc, what,
                    ),
                )
            }
            InstantiationError::CpuPlatform { platform, field, what } => {
                Error::invalid_value(
                    field,
                    format!(
                        "CPU platform \"{}\" does not support {}",
                        platform.map(|p| p.name()).unwrap_or("default"),
                        what
                    ),
                )
            }
        }
    }
}

impl PlatformDefinition {
    pub fn definition_for(
        virtual_platform: VmmVirtualPlatform,
        cpu_platform: Option<VmmCpuPlatform>,
    ) -> Self {
        Self { virtual_platform, cpu_platform }
    }

    /// Does this platform definition's presence of SMT comport with the number
    /// of vCPUs for this instance?
    fn check_smt(&self, num_cpus: u16) -> Result<(), InstantiationError> {
        let has_smt = match self.virtual_platform {
            // `CpuPlatform::AmdMilan` under GenericV0 happens to report L1 and
            // L2 caches as being shared as if there was SMT, but the rest of
            // the CPU topology does not indicate SMT.
            VmmVirtualPlatform::GenericV0P0 => false,
            VmmVirtualPlatform::GenericV1P0 => true,
            VmmVirtualPlatform::GenericV1P1 => true,
        };

        if has_smt {
            if !num_cpus.is_multiple_of(2) {
                return Err(InstantiationError::VirtualPlatform {
                    platform: self.virtual_platform,
                    field: "ncpus",
                    what: "odd vCPU counts".to_string(),
                });
            }
        }

        Ok(())
    }

    /// Check that this platform definition permits the desired value of other
    /// settings on the instance. The list of "other settings" is grown
    /// as needed, since generally most values are allowed - virtual platforms
    /// don't really relate to auto-restart status, for example!
    pub fn check_instance_settings(
        &self,
        num_cpus: u16,
    ) -> Result<(), InstantiationError> {
        self.check_smt(num_cpus)?;

        match self.virtual_platform {
            // The `GenericV0` virtual platform has a somewhat bogus CPU
            // topology of "one thread per socket". Some guests don't even
            // tolerate 64 sockets well (see Propolis#1147). It's possible that
            // guest CPU platforms with x2APIC could support these higher vCPU
            // (and socket) counts, but we don't (and probably won't) test such
            // configurations. Let's just avoid the problem entirely until
            // someone asks:
            VmmVirtualPlatform::GenericV0P0 => {
                if num_cpus > MAX_CPUS_NO_X2APIC {
                    return Err(InstantiationError::VirtualPlatform {
                        platform: self.virtual_platform,
                        field: "ncpus",
                        what: format!(
                            "vCPU counts above {}",
                            MAX_CPUS_NO_X2APIC
                        ),
                    });
                }
            }
            // `GenericV1P0` more reasonably supports vCPU counts above 254,
            // with them all being in one socket, but does not provide the
            // Extended Destination ID enlightenment which would allow
            // higher-numbered vCPUs to be usable.
            VmmVirtualPlatform::GenericV1P0 => {
                if num_cpus > MAX_CPUS_NO_X2APIC {
                    return Err(InstantiationError::VirtualPlatform {
                        platform: self.virtual_platform,
                        field: "ncpus",
                        what: format!(
                            "vCPU counts above {}",
                            MAX_CPUS_NO_X2APIC
                        ),
                    });
                }
            }
            VmmVirtualPlatform::GenericV1P1 => {
                // A pessimistic assumption, but practically speaking "None"
                // means the caller will later choose `amd_milan` as the "most
                // generic" platform at instance-start-time.
                let supports_x2apic = self
                    .cpu_platform
                    .map(|plat| plat.supports_x2apic())
                    .unwrap_or(false);
                if supports_x2apic {
                    if num_cpus > MAX_CPUS_X2APIC {
                        return Err(InstantiationError::VirtualPlatform {
                            platform: self.virtual_platform,
                            field: "ncpus",
                            what: format!(
                                "vCPU counts above {}",
                                MAX_CPUS_X2APIC
                            ),
                        });
                    }
                } else {
                    if num_cpus > MAX_CPUS_NO_X2APIC {
                        return Err(InstantiationError::CpuPlatform {
                            platform: self.cpu_platform,
                            field: "ncpus",
                            what: format!(
                                "vCPU counts above {}",
                                MAX_CPUS_NO_X2APIC
                            ),
                        });
                    }
                }
            }
        }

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
        match vmm.virtual_platform {
            db::model::VmmVirtualPlatform::GenericV0P0 => {
                versions::generic_v0::generate_vmm_spec(
                    self, reason, instance, vmm, disks, nics, ssh_keys,
                )
                .await
            }
            db::model::VmmVirtualPlatform::GenericV1P0 => {
                versions::generic_v1::generate_vmm_spec(
                    self, reason, instance, vmm, disks, nics, ssh_keys,
                )
                .await
            }
            db::model::VmmVirtualPlatform::GenericV1P1 => {
                versions::generic_v1::generate_vmm_spec_v1p1(
                    self, reason, instance, vmm, disks, nics, ssh_keys,
                )
                .await
            }
        }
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
