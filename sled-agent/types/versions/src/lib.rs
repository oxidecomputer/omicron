// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Versioned types for the Sled Agent API.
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
#[path = "initial/mod.rs"]
pub mod v1;
#[path = "add_dual_stack_shared_network_interfaces/mod.rs"]
pub mod v10;
#[path = "add_dual_stack_external_ip_config/mod.rs"]
pub mod v11;
#[path = "add_health_monitor/mod.rs"]
pub mod v12;
#[path = "add_trust_quorum/mod.rs"]
pub mod v13;
#[path = "measurements/mod.rs"]
pub mod v14;
#[path = "add_trust_quorum_status/mod.rs"]
pub mod v15;
#[path = "measurement_proper_inventory/mod.rs"]
pub mod v16;
#[path = "two_types_of_delegated_zvol/mod.rs"]
pub mod v17;
#[path = "add_attached_subnets/mod.rs"]
pub mod v18;
#[path = "add_rot_attestation/mod.rs"]
pub mod v19;
#[path = "bgp_v6/mod.rs"]
pub mod v20;
#[path = "remove_health_monitor_keep_checks/mod.rs"]
pub mod v22;
#[path = "add_zpool_health_to_inventory/mod.rs"]
pub mod v24;
#[path = "bootstore_versioning/mod.rs"]
pub mod v25;
#[path = "rack_network_config_not_optional/mod.rs"]
pub mod v26;
#[path = "modify_services_in_inventory/mod.rs"]
pub mod v28;
#[path = "add_vsock_component/mod.rs"]
pub mod v29;
#[path = "add_switch_zone_operator_policy/mod.rs"]
pub mod v3;
#[path = "stronger_bgp_unnumbered_types/mod.rs"]
pub mod v30;
#[path = "add_icmpv6_firewall_support/mod.rs"]
pub mod v31;
#[path = "make_all_external_ip_fields_optional/mod.rs"]
pub mod v32;
#[path = "bootstore_service_nat/mod.rs"]
pub mod v33;
#[path = "modify_svcs_types/mod.rs"]
pub mod v34;
#[path = "modify_svc_enabled_not_online_state/mod.rs"]
pub mod v37;
#[path = "bootstore_service_nat_generation/mod.rs"]
pub mod v39;
#[path = "add_nexus_lockstep_port_to_inventory/mod.rs"]
pub mod v4;
#[path = "add_fmd_to_inventory/mod.rs"]
pub mod v40;
#[path = "add_instance_primary_nic_mtu/mod.rs"]
pub mod v41;
#[path = "non_empty_uplink_ports/mod.rs"]
pub mod v42;
#[path = "inventory_baseboard_id/mod.rs"]
pub mod v43;
#[path = "propolis_nvme_vwc/mod.rs"]
pub mod v44;
#[path = "modify_svc_state_enum/mod.rs"]
pub mod v46;
#[path = "bgp_peer_src_addr/mod.rs"]
pub mod v47;
#[path = "allow_ddm_traffic/mod.rs"]
pub mod v48;
#[path = "add_update_disposition/mod.rs"]
pub mod v49;
#[path = "typed_sled_config_generation/mod.rs"]
pub mod v50;
#[path = "multiple_zone_external_ips/mod.rs"]
pub mod v51;
#[path = "typed_artifact_config_generation/mod.rs"]
pub mod v52;
#[path = "add_instance_manager_status_to_inventory/mod.rs"]
pub mod v53;
#[path = "add_log_time_range/mod.rs"]
pub mod v54;
#[path = "artifact_hash_schema/mod.rs"]
pub mod v55;
#[path = "add_rack_id_to_inventory/mod.rs"]
pub mod v57;
#[path = "instance_attached_subnets_map/mod.rs"]
pub mod v59;
#[path = "add_probe_put_endpoint/mod.rs"]
pub mod v6;
#[path = "add_multirack_join_service_status/mod.rs"]
pub mod v60;
#[path = "trust_quorum_nullable_responses/mod.rs"]
pub mod v61;
#[path = "add_sled_registration_info/mod.rs"]
pub mod v62;
#[path = "multirack_join_complete_generation/mod.rs"]
pub mod v63;
#[path = "trust_quorum_members/mod.rs"]
pub mod v64;
#[path = "add_disk_location_to_inventory/mod.rs"]
pub mod v65;
#[path = "add_acpi_shutdown_timeout/mod.rs"]
pub mod v66;
#[path = "wicket_ssh_auth/mod.rs"]
pub mod v67;
#[path = "propolis_cpu_topology/mod.rs"]
pub mod v68;
#[path = "add_helios_rot/mod.rs"]
pub mod v69;
#[path = "multicast_support/mod.rs"]
pub mod v7;
#[path = "propolis_ext_dest_id/mod.rs"]
pub mod v70;
#[path = "remove_bootstore_service_nat_generation/mod.rs"]
pub mod v71;
#[path = "delegate_zvol_to_propolis/mod.rs"]
pub mod v9;
