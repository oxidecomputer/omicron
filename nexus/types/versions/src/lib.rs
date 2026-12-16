// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Versioned types for the Nexus external API.
//!
//! # Adding a new API version
//!
//! When adding a new API version N with added or changed types:
//!
//! 1. Create `<version_name>/mod.rs`, where `<version_name>` is the lowercase
//!    form of the new version's identifier, as defined in the API trait's
//!    `api_versions!` macro.
//!
//! 2. Add to the end of this list:
//!
//!    ```rust,ignore
//!    #[path = "<version_name>/mod.rs"]
//!    pub mod vN;
//!    ```
//!
//! 3. Add your types to the new module, mirroring the module structure from
//!    earlier versions.
//!
//! 4. Update `latest.rs` with new and updated types from the new version.
//!
//! For more information, see the [detailed guide] and [RFD 619].
//!
//! [detailed guide]: https://github.com/oxidecomputer/dropshot-api-manager/blob/main/guides/new-version.md
//! [RFD 619]: https://rfd.shared.oxide.computer/rfd/619

mod impls;
pub mod latest;
mod unrepresentable;
pub use unrepresentable::Unrepresentable;
#[path = "initial/mod.rs"]
pub mod v2025_11_20_00;
#[path = "local_storage/mod.rs"]
pub mod v2025_12_03_00;
#[path = "bgp_peer_collision_state/mod.rs"]
pub mod v2025_12_12_00;
#[path = "ip_version_and_multiple_default_pools/mod.rs"]
pub mod v2025_12_23_00;
#[path = "silo_project_ip_version_and_pool_type/mod.rs"]
pub mod v2026_01_01_00;
#[path = "dual_stack_nics/mod.rs"]
pub mod v2026_01_03_00;
#[path = "pool_selection_enums/mod.rs"]
pub mod v2026_01_05_00;
#[path = "multicast_implicit_lifecycle_updates/mod.rs"]
pub mod v2026_01_08_00;
#[path = "audit_log_auth_method_enum/mod.rs"]
pub mod v2026_01_15_00;
#[path = "audit_log_credential_id/mod.rs"]
pub mod v2026_01_15_01;
#[path = "rename_address_selector_to_address_allocator/mod.rs"]
pub mod v2026_01_16_00;
#[path = "external_subnet_attachment/mod.rs"]
pub mod v2026_01_16_01;
#[path = "trust_quorum_add_sleds_and_get_latest_config/mod.rs"]
pub mod v2026_01_21_00;
#[path = "floating_ip_allocator_update/mod.rs"]
pub mod v2026_01_22_00;
#[path = "dual_stack_ephemeral_ip/mod.rs"]
pub mod v2026_01_23_00;
#[path = "instances_external_subnets/mod.rs"]
pub mod v2026_01_30_00;
#[path = "read_only_disks/mod.rs"]
pub mod v2026_01_30_01;
#[path = "read_only_disks_nullable/mod.rs"]
pub mod v2026_01_31_00;
#[path = "bgp_unnumbered_peers/mod.rs"]
pub mod v2026_02_13_01;
#[path = "add_time_fields_to_users/mod.rs"]
pub mod v2026_03_02_00;
#[path = "switch_slot_enum/mod.rs"]
pub mod v2026_03_06_01;
#[path = "multicast_drop_mvlan/mod.rs"]
pub mod v2026_03_14_00;
#[path = "rename_prefix_len/mod.rs"]
pub mod v2026_03_23_00;
#[path = "subnet_pool_utilization_remaining/mod.rs"]
pub mod v2026_03_25_00;
#[path = "stronger_bgp_unnumbered_types/mod.rs"]
pub mod v2026_04_16_00;
#[path = "remove_duplicated_networking_types/mod.rs"]
pub mod v2026_05_07_00;
#[path = "manual_disk_adoption/mod.rs"]
pub mod v2026_05_08_00;
#[path = "add_contact_support_to_update_status/mod.rs"]
pub mod v2026_05_20_00;
#[path = "image_block_size_type/mod.rs"]
pub mod v2026_06_04_00;
#[path = "external_jumbo_frames/mod.rs"]
pub mod v2026_06_05_00;
#[path = "instance_cpu_type_turin_v2/mod.rs"]
pub mod v2026_06_08_00;
#[path = "bgp_configuration_update/mod.rs"]
pub mod v2026_06_10_00;
#[path = "add_system_ip_pool_apis/mod.rs"]
pub mod v2026_06_11_00;
#[path = "sled_slot/mod.rs"]
pub mod v2026_08_12_00;
#[path = "alert_list/mod.rs"]
pub mod v2026_08_14_00;
#[path = "bgp_peer_src_addr/mod.rs"]
pub mod v2026_08_14_01;
#[path = "project_and_vpc_create_defaults/mod.rs"]
pub mod v2026_09_08_00;
#[path = "alert_payload/mod.rs"]
pub mod v2026_09_11_00;
#[path = "remove_silo_discoverable/mod.rs"]
pub mod v2026_09_15_00;
#[path = "artifact_hash_schema/mod.rs"]
pub mod v2026_10_13_00;
#[path = "sled_add_precheck_overrides/mod.rs"]
pub mod v2026_10_29_00;
#[path = "unadopted_rack_list/mod.rs"]
pub mod v2026_11_04_00;
#[path = "problems/mod.rs"]
pub mod v2026_11_05_00;
#[path = "instance_acpi_shutdown/mod.rs"]
pub mod v2026_11_11_00;
#[path = "add_version_endpoint/mod.rs"]
pub mod v2026_11_21_00;
#[path = "expunge_precheck/mod.rs"]
pub mod v2026_11_24_00;
#[path = "instance_stop_timeout_seconds/mod.rs"]
pub mod v2026_11_30_00;
#[path = "adopt_rack/mod.rs"]
pub mod v2026_12_01_00;
#[path = "add_operator_notes_to_update_status/mod.rs"]
pub mod v2026_12_02_00;
#[path = "wicket_ssh_auth/mod.rs"]
pub mod v2026_12_02_01;
#[path = "expunge_precheck_control_plane/mod.rs"]
pub mod v2026_12_07_00;
#[path = "sled_expunge_requests/mod.rs"]
pub mod v2026_12_08_00;
#[path = "silo_login_agreement/mod.rs"]
pub mod v2026_12_10_00;
#[path = "instance_cpu_type_turin_v3/mod.rs"]
pub mod v2026_12_10_01;
#[path = "rename_sled_expunge_params/mod.rs"]
pub mod v2026_12_11_00;
#[path = "stabilize_lldp_and_link_state_types/mod.rs"]
pub mod v2026_12_11_01;
#[path = "add_problem_resolutions/mod.rs"]
pub mod v2026_12_14_00;
#[path = "multicast_member_parent_kind/mod.rs"]
pub mod v2026_12_14_01;
#[path = "instance_virtual_platforms/mod.rs"]
pub mod v2026_12_15_00;
#[path = "wicket_ssh_auth_rsa_keysize/mod.rs"]
pub mod v2026_12_15_01;
#[path = "instance_ext_dest_id/mod.rs"]
pub mod v2026_12_15_02;
#[path = "multicast_ssm_docs/mod.rs"]
pub mod v2026_12_16_00;
#[path = "multicast_checked_joins/mod.rs"]
pub mod v2026_12_16_01;
