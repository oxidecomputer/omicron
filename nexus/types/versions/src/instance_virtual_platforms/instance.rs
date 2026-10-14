// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use api_identity::ObjectIdentity;
use omicron_common::api::external::{
    ByteCount, Hostname, IdentityMetadata, IdentityMetadataCreateParams,
    NameOrId, Nullable, ObjectIdentity,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Unrepresentable;
use crate::v2025_11_20_00::instance::{
    InstanceAutoRestartPolicy, UserData, bool_true,
};
use crate::v2026_01_03_00::instance::InstanceNetworkInterfaceAttachment;
use crate::v2026_01_05_00::instance::ExternalIpCreate;
use crate::v2026_01_08_00::multicast::MulticastGroupJoinSpec;

use crate::v2025_11_20_00::instance::InstanceAutoRestartStatus;
use crate::v2025_11_20_00::instance::InstanceCpuCount;
use crate::v2025_11_20_00::instance::InstanceRuntimeState;
use crate::v2026_06_05_00::instance::InstanceDiskAttachment;
use crate::v2026_06_08_00::instance::InstanceCpuPlatform;
use crate::v2026_11_30_00;
use crate::v2026_11_30_00::instance::StopTimeoutSeconds;

/// The baseline configuration for an instance's emulated hardware.
///
/// Instance virtual platforms specify guest software's perception of emulated
/// hardware's identifiers, features, and in some cases, behavior. Virtual
/// platform names have two parts: their "kind" (`Initial`, `Generic`, etc), and
/// a "version". An instance that operates correctly on one kind of virtual
/// platform is expected to operate correctly without operator intervention on a
/// later version of that virtual platform. There are no compatibility
/// expectations when changing an instance between kinds of virtual platform.
///
/// Virtual platforms with the "Latest" version refer to whichever version of
/// that kind is most recent. When an instance is started with a virtual
/// platform of the "Latest" version, the latest specific version of that kind
/// of platform is used, and the virtual machine continues to have that specific
/// version of virtual platform until it is stopped.
///
/// ## Compatibility
///
/// As an example of the differences that can exist across kinds of virtual
/// platform, the `Initial` virtual platform violates the NVMe specification in
/// padding for controller identity fields, while other kinds of virtual
/// platform pad these fields correctly. By changing NVMe serial number padding,
/// guest software may see determine that device serial numbers have changed. As
/// device's serial number should never change over its lifetime, there is no
/// expectation guest software can tolerate this change autonomously, and this
/// padding can only change across kinds of virtual platform.
///
/// Many potential changes to virtual platforms are expected to be tolerated by
/// guest software, and more appropriately included as different versions of a
/// particular kind of virtual platform. For example, an emulated NVMe device
/// may not generate asynchronous events on some version of a virtual platform,
/// with a later virtual platform opting into the generation of asynchronous
/// events.
///
/// TODO: probably want kinds of virtual platforms (and advice in moving between
/// them) in oxidecomputer/docs instead of here?
#[derive(Copy, Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum InstanceVirtualPlatform {
    InitialV1,
    InitialLatest,
    GenericV1,
    GenericLatest,
}

/// View of an Instance
#[derive(ObjectIdentity, Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct Instance {
    // TODO is flattening here the intent in RFD 4?
    #[serde(flatten)]
    pub identity: IdentityMetadata,

    /// ID for the project containing this instance
    pub project_id: Uuid,

    /// The virtual platform for this instance.
    ///
    /// An instance's virtual platform specifies guest software's perception of
    /// emulated hardware's identifiers, features, and in some cases, behavior.
    /// See the documentation of `InstanceVirtualPlatform` for more details.
    pub virtual_platform: InstanceVirtualPlatform,

    /// The virtual platform for this instance's virtual machine, if the
    /// instance is running. Otherwise, this is `null`.
    ///
    /// This field expresses which `*_v<N>` value of `virtual_platform` was
    /// chosen at instance start time. If the value of `virtual_platform`
    /// selects a specific virtual platform version, this field will match
    /// `virtual_platform`. If the value of `virtual_platform` is a symbolic
    /// value, like `turin_latest`, this field will report which
    /// `InstanceVirtualPlatform`'s `turin_v<N>` was chosen for the instance's
    /// virtual machine.
    ///
    /// Note that for `*_latest` values in `virtual_platform`, this field may
    /// not reflect the current latest version of that virtual platform kind.
    /// This can occur if, for example, an instance is started while Oxide rack
    /// software is updating to a software version with additional virtual
    /// platform versions.
    pub effective_virtual_platform: Option<InstanceVirtualPlatform>,

    /// Number of CPUs allocated for this instance.
    pub ncpus: InstanceCpuCount,
    /// Memory allocated for this instance.
    pub memory: ByteCount,
    /// RFC1035-compliant hostname for the instance.
    pub hostname: String,

    /// The ID of the disk used to boot this instance, if a specific one is assigned.
    pub boot_disk_id: Option<Uuid>,

    #[serde(flatten)]
    pub runtime: InstanceRuntimeState,

    #[serde(flatten)]
    pub auto_restart_status: InstanceAutoRestartStatus,

    /// The CPU platform for this instance. If this is `null`, the instance
    /// requires no particular CPU platform.
    pub cpu_platform: Option<InstanceCpuPlatform>,

    /// When true, this instance has opted in to jumbo frames (8500 byte MTU)
    /// on its primary network interface. The effective MTU also depends on
    /// the fleet-wide jumbo-frames opt-in; if that is disabled, the primary
    /// interface uses the default MTU regardless of this value. Changes only
    /// take effect on the next instance restart.
    pub enable_jumbo_frames: bool,

    /// How long the guest is given to shut itself down before it is forcibly
    /// powered off, after an ACPI power button press.
    ///
    /// If the timeout period is configured for zero seconds, the instance is
    /// stopped as if power was immediately pulled; no notification is sent to
    /// the guest.
    ///
    /// This timeout period applies when the instance is non-forcefully stopped
    /// for any reason, including when waiting for a guest to stop as part of a
    /// call to the `instance_reboot` API. A stop or reboot request with
    /// `force: true` bypasses this timeout.
    pub stop_timeout_seconds: StopTimeoutSeconds,
}

impl From<v2026_11_30_00::instance::Instance> for Instance {
    fn from(value: v2026_11_30_00::instance::Instance) -> Self {
        Instance {
            identity: value.identity,
            project_id: value.project_id,
            ncpus: value.ncpus,
            memory: value.memory,
            hostname: value.hostname,
            boot_disk_id: value.boot_disk_id,
            runtime: value.runtime,
            auto_restart_status: value.auto_restart_status,
            cpu_platform: value.cpu_platform,
            virtual_platform: InstanceVirtualPlatform::InitialLatest,
            effective_virtual_platform: panic!("TODO: when do we convert old instances to new?"),
            enable_jumbo_frames: value.enable_jumbo_frames,
            stop_timeout_seconds: value.stop_timeout_seconds,
        }
    }
}

impl TryFrom<Instance> for v2026_11_30_00::instance::Instance {
    type Error = Unrepresentable;

    fn try_from(value: Instance) -> Result<Self, Self::Error> {
        if value.virtual_platform != InstanceVirtualPlatform::InitialLatest {
            return Err(Unrepresentable {
                what: "a virtual platform other than \"initial_latest\"",
            });
        }
        Ok(v2026_11_30_00::instance::Instance {
            identity: value.identity,
            project_id: value.project_id,
            ncpus: value.ncpus,
            memory: value.memory,
            hostname: value.hostname,
            boot_disk_id: value.boot_disk_id,
            runtime: value.runtime,
            auto_restart_status: value.auto_restart_status,
            cpu_platform: value.cpu_platform,
            enable_jumbo_frames: value.enable_jumbo_frames,
            stop_timeout_seconds: value.stop_timeout_seconds,
        })
    }
}

/// Create-time parameters for an `Instance`
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct InstanceCreate {
    #[serde(flatten)]
    pub identity: IdentityMetadataCreateParams,
    /// An instance's virtual platform specifies guest software's perception of
    /// emulated hardware's identifiers, features, and in some cases, behavior.
    ///
    /// Some combinations of vCPU count, CPU platform, and memory may require
    /// specific virtual platforms, or be incompatible with other virtual
    /// platforms.  See the documentation of `InstanceVirtualPlatform` for
    /// more details.
    pub virtual_platform: InstanceVirtualPlatform,
    /// The number of vCPUs to be allocated to the instance.
    pub ncpus: InstanceCpuCount,
    /// The amount of RAM (in bytes) to be allocated to the instance.
    pub memory: ByteCount,
    /// The hostname to be assigned to the instance.
    pub hostname: Hostname,
    /// User data for instance initialization systems (such as cloud-init).
    /// Must be a Base64-encoded string, as specified in RFC 4648 § 4 (+ and /
    /// characters with padding). Maximum 32 KiB unencoded data.
    #[serde(default, with = "UserData")]
    pub user_data: Vec<u8>,
    /// The network interfaces to be created for this instance.
    #[serde(default)]
    pub network_interfaces: InstanceNetworkInterfaceAttachment,
    /// The external IP addresses provided to this instance.
    ///
    /// By default, all instances have outbound connectivity, but no inbound
    /// connectivity. These external addresses can be used to provide a fixed,
    /// known IP address for making inbound connections to the instance.
    #[serde(default)]
    pub external_ips: Vec<ExternalIpCreate>,
    /// Multicast groups this instance should join at creation.
    ///
    /// Groups can be specified by name, UUID, or IP address. Non-existent
    /// groups are created automatically.
    #[serde(default)]
    pub multicast_groups: Vec<MulticastGroupJoinSpec>,
    /// A list of disks to be attached to the instance.
    ///
    /// Disk attachments of type "create" will be created, while those of type
    /// "attach" must already exist.
    ///
    /// The order of this list does not guarantee a boot order for the
    /// instance. Use the boot_disk attribute to specify a boot disk. When
    /// boot_disk is specified it will count against the disk attachment limit.
    #[serde(default)]
    pub disks: Vec<InstanceDiskAttachment>,
    /// The disk the instance is configured to boot from.
    ///
    /// This disk can either be attached if it already exists or created along
    /// with the instance.
    ///
    /// Specifying a boot disk is optional but recommended to ensure
    /// predictable boot behavior. The boot disk can be set during instance
    /// creation or later if the instance is stopped. The boot disk counts
    /// against the disk attachment limit.
    ///
    /// An instance that does not have a boot disk set will use the boot
    /// options specified in its UEFI settings, which are controlled by both
    /// the instance's UEFI firmware and the guest operating system. Boot
    /// options can change as disks are attached and detached, which may
    /// result in an instance that only boots to the EFI shell until a boot
    /// disk is set.
    #[serde(default)]
    pub boot_disk: Option<InstanceDiskAttachment>,
    /// An allowlist of SSH public keys to be transferred to the instance via
    /// cloud-init during instance creation.
    ///
    /// If not provided, all SSH public keys from the user's profile will be
    /// sent. If an empty list is provided, no public keys will be transmitted
    /// to the instance.
    pub ssh_public_keys: Option<Vec<NameOrId>>,
    /// Should this instance be started upon creation; true by default.
    #[serde(default = "bool_true")]
    pub start: bool,
    /// The auto-restart policy for this instance.
    ///
    /// This policy determines whether the instance should be automatically
    /// restarted by the control plane on failure. If this is `null`, no
    /// auto-restart policy will be explicitly configured for this instance,
    /// and the control plane will select the default policy when determining
    /// whether the instance can be automatically restarted.
    ///
    /// Currently, the global default auto-restart policy is "best-effort",
    /// so instances with `null` auto-restart policies will be automatically
    /// restarted. However, in the future, the default policy may be
    /// configurable through other mechanisms, such as on a per-project
    /// basis. In that case, any configured default policy will be used if
    /// this is `null`.
    #[serde(default)]
    pub auto_restart_policy: Option<InstanceAutoRestartPolicy>,
    /// Anti-affinity groups to which this instance should be added.
    #[serde(default)]
    pub anti_affinity_groups: Vec<NameOrId>,
    /// The CPU platform to be used for this instance. If this is `null`, the
    /// instance requires no particular CPU platform; when it is started the
    /// instance will have the most general CPU platform supported by the sled
    /// it is placed on when started.
    #[serde(default)]
    pub cpu_platform: Option<InstanceCpuPlatform>,
    /// Enable jumbo frames (8500 byte MTU) on the instance's primary network
    /// interface. Requires the fleet-wide jumbo-frames opt-in to be enabled
    /// by an operator; otherwise this field must be `false`. Changes only take
    /// effect on the next instance restart.
    #[serde(default)]
    pub enable_jumbo_frames: bool,
    /// How long the guest is given to shut itself down before it is forcibly
    /// powered off, after an ACPI power button press.
    ///
    /// If the timeout period is configured for zero seconds, the instance is
    /// stopped as if power was immediately pulled; no notification is sent to
    /// the guest.
    ///
    /// This timeout period applies when the instance is non-forcefully stopped
    /// for any reason, including when waiting for a guest to stop as part of a
    /// call to the `instance_reboot` API. A stop or reboot request with
    /// `force: true` bypasses this timeout.
    ///
    /// If not provided, the timeout period will be set to zero, meaning instance
    /// stop will be immediate with no notification.
    #[serde(default)]
    pub stop_timeout_seconds: StopTimeoutSeconds,
}

impl From<v2026_11_30_00::instance::InstanceCreate> for InstanceCreate {
    fn from(old: v2026_11_30_00::instance::InstanceCreate) -> Self {
        InstanceCreate {
            identity: old.identity,
            virtual_platform: InstanceVirtualPlatform::InitialLatest,
            ncpus: old.ncpus,
            memory: old.memory,
            hostname: old.hostname,
            user_data: old.user_data,
            network_interfaces: old.network_interfaces,
            external_ips: old.external_ips,
            multicast_groups: old.multicast_groups,
            disks: old.disks,
            boot_disk: old.boot_disk,
            ssh_public_keys: old.ssh_public_keys,
            start: old.start,
            auto_restart_policy: old.auto_restart_policy,
            anti_affinity_groups: old.anti_affinity_groups,
            cpu_platform: old.cpu_platform,
            enable_jumbo_frames: old.enable_jumbo_frames,
            stop_timeout_seconds: old.stop_timeout_seconds,
        }
    }
}

/// Parameters of an `Instance` that can be reconfigured after creation.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct InstanceUpdate {
    /// An instance's virtual platform specifies guest software's perception of
    /// emulated hardware's identifiers, features, and in some cases, behavior.
    ///
    /// Some combinations of vCPU count, CPU platform, and memory may require
    /// specific virtual platforms, or be incompatible with other virtual
    /// platforms.  See the documentation of `InstanceVirtualPlatform` for
    /// more details.
    pub virtual_platform: InstanceVirtualPlatform,

    /// The number of vCPUs to be allocated to the instance.
    pub ncpus: InstanceCpuCount,

    /// The amount of RAM (in bytes) to be allocated to the instance.
    pub memory: ByteCount,

    /// The disk the instance is configured to boot from.
    ///
    /// Setting a boot disk is optional but recommended to ensure predictable
    /// boot behavior. The boot disk can be set during instance creation or
    /// later if the instance is stopped. The boot disk counts against the
    /// disk attachment limit.
    ///
    /// An instance that does not have a boot disk set will use the boot
    /// options specified in its UEFI settings, which are controlled by both
    /// the instance's UEFI firmware and the guest operating system. Boot
    /// options can change as disks are attached and detached, which may
    /// result in an instance that only boots to the EFI shell until a boot
    /// disk is set.
    pub boot_disk: Nullable<NameOrId>,

    /// The auto-restart policy for this instance.
    ///
    /// This policy determines whether the instance should be automatically
    /// restarted by the control plane on failure. If this is `null`, any
    /// explicitly configured auto-restart policy will be unset, and the
    /// control plane will select the default policy when determining whether
    /// the instance can be automatically restarted.
    ///
    /// Currently, the global default auto-restart policy is "best-effort",
    /// so instances with `null` auto-restart policies will be automatically
    /// restarted. However, in the future, the default policy may be
    /// configurable through other mechanisms, such as on a per-project
    /// basis. In that case, any configured default policy will be used if
    /// this is `null`.
    pub auto_restart_policy: Nullable<InstanceAutoRestartPolicy>,

    /// The CPU platform to be used for this instance. If this is `null`,
    /// the instance requires no particular CPU platform; when it is started
    /// the instance will have the most general CPU platform supported by
    /// the sled it is initially placed on.
    pub cpu_platform: Nullable<InstanceCpuPlatform>,

    /// Multicast groups this instance should join.
    ///
    /// When specified, this replaces the instance's current multicast group
    /// membership with the new set of groups. The instance will leave any
    /// groups not listed here and join any new groups that are specified.
    ///
    /// Each entry can specify the group by name, UUID, or IP address, along with
    /// optional source IP filtering for SSM (Source-Specific Multicast). When
    /// a group doesn't exist, it will be implicitly created using the default
    /// multicast pool (or you can specify `ip_version` to disambiguate if needed).
    ///
    /// If not provided, the instance's multicast group membership will not
    /// be changed.
    #[serde(default)]
    pub multicast_groups: Option<Vec<MulticastGroupJoinSpec>>,

    /// Update the per-instance jumbo-frames opt-in. Setting this to `true`
    /// requires the fleet-wide jumbo-frames opt-in to be enabled. Changes only
    /// take effect on the next instance restart.
    pub enable_jumbo_frames: bool,

    /// How long the guest is given to shut itself down before it is forcibly
    /// powered off, after an ACPI power button press.
    ///
    /// If the timeout period is configured for zero seconds, the instance is
    /// stopped as if power was immediately pulled; no notification is sent to
    /// the guest.
    ///
    /// This timeout period applies when the instance is non-forcefully stopped
    /// for any reason, including when waiting for a guest to stop as part of a
    /// call to the `instance_reboot` API. A stop or reboot request with
    /// `force: true` bypasses this timeout.
    ///
    /// This timeout applies starting from the next instance stop after the
    /// update completes; if a shutdown is in progress when the instance is
    /// updated, that in-progress shutdown's timeout (if any) is not altered.
    pub stop_timeout_seconds: StopTimeoutSeconds,
}

impl From<v2026_11_30_00::instance::InstanceUpdate> for InstanceUpdate {
    fn from(old: v2026_11_30_00::instance::InstanceUpdate) -> Self {
        Self {
            virtual_platform: InstanceVirtualPlatform::InitialLatest,
            ncpus: old.ncpus,
            memory: old.memory,
            boot_disk: old.boot_disk,
            auto_restart_policy: old.auto_restart_policy,
            cpu_platform: old.cpu_platform,
            multicast_groups: old.multicast_groups,
            enable_jumbo_frames: old.enable_jumbo_frames,
            stop_timeout_seconds: old.stop_timeout_seconds,
        }
    }
}
