// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Describes the Diesel database schema.
//!
//! NOTE: Should be kept up-to-date with dbinit.sql.

use diesel::{
    allow_columns_to_appear_in_same_group_by_clause,
    allow_tables_to_appear_in_same_query, joinable,
};

/// Shadow of `diesel::table!` that also auto-registers table metadata
/// into the test-only `DIESEL_TABLES` list for validation.
macro_rules! table {
    // Variant: with primary key
    ($table_name:ident ($($pk:tt)*) {
        $($col_name:ident -> $col_type:ty),* $(,)?
    }) => {
        diesel::table! {
            $table_name ($($pk)*) { $($col_name -> $col_type,)* }
        }
        $crate::__register_table!($table_name; $($col_name),*);
    };
    // Variant: without primary key
    ($table_name:ident {
        $($col_name:ident -> $col_type:ty),* $(,)?
    }) => {
        diesel::table! {
            $table_name { $($col_name -> $col_type,)* }
        }
        $crate::__register_table!($table_name; $($col_name),*);
    };
}

table! {
    disk (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,
        project_id -> Uuid,
        disk_state -> Text,
        attach_instance_id -> Nullable<Uuid>,
        state_generation -> Int8,
        slot -> Nullable<Int2>,
        time_state_updated -> Timestamptz,
        size_bytes -> Int8,
        block_size -> crate::enums::BlockSizeEnum,
        disk_type -> crate::enums::DiskTypeEnum,
    }
}

table! {
    disk_type_crucible (disk_id) {
        disk_id -> Uuid,
        volume_id -> Uuid,
        origin_snapshot -> Nullable<Uuid>,
        origin_image -> Nullable<Uuid>,
        pantry_address -> Nullable<Text>,
        read_only -> Bool,
    }
}

allow_tables_to_appear_in_same_query!(
    disk,
    disk_type_crucible,
    disk_type_local_storage,
);

allow_tables_to_appear_in_same_query!(
    disk,
    local_storage_unencrypted_dataset_allocation,
);

allow_tables_to_appear_in_same_query!(volume, disk_type_crucible);
allow_tables_to_appear_in_same_query!(
    disk_type_crucible,
    virtual_provisioning_resource
);

table! {
    image (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        silo_id -> Uuid,
        project_id -> Nullable<Uuid>,
        volume_id -> Uuid,
        url -> Nullable<Text>,
        os -> Text,
        version -> Text,
        digest -> Nullable<Text>,
        block_size -> crate::enums::BlockSizeEnum,
        size_bytes -> Int8,
    }
}

table! {
    project_image (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        silo_id -> Uuid,
        project_id -> Uuid,
        volume_id -> Uuid,
        url -> Nullable<Text>,
        os -> Text,
        version -> Text,
        digest -> Nullable<Text>,
        block_size -> crate::enums::BlockSizeEnum,
        size_bytes -> Int8,
    }
}

table! {
    silo_image (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        silo_id -> Uuid,
        volume_id -> Uuid,
        url -> Nullable<Text>,
        os -> Text,
        version -> Text,
        digest -> Nullable<Text>,
        block_size -> crate::enums::BlockSizeEnum,
        size_bytes -> Int8,
    }
}

table! {
    switch_port (id) {
        id -> Uuid,
        rack_id -> Uuid,
        port_name -> Text,
        port_settings_id -> Nullable<Uuid>,
        switch_slot -> crate::enums::SwitchSlotEnum,
    }
}

table! {
    switch_port_settings_group (id) {
        id -> Uuid,
        port_settings_id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
    }
}

table! {
    switch_port_settings_groups (port_settings_id, port_settings_group_id) {
        port_settings_id -> Uuid,
        port_settings_group_id -> Uuid,
    }
}

table! {
    switch_port_settings (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
    }
}

table! {
    switch_port_settings_port_config (port_settings_id) {
        port_settings_id -> Uuid,
        geometry -> crate::enums::SwitchPortGeometryEnum,
        allow_ddm_traffic -> Bool,
    }
}

table! {
    switch_port_settings_link_config (port_settings_id, link_name) {
        port_settings_id -> Uuid,
        link_name -> Text,
        mtu -> Int4,
        fec -> Nullable<crate::enums::SwitchLinkFecEnum>,
        speed -> crate::enums::SwitchLinkSpeedEnum,
        autoneg -> Bool,
        lldp_link_config_id -> Nullable<Uuid>,
        tx_eq_config_id -> Nullable<Uuid>,
    }
}

table! {
    lldp_link_config (id) {
        id -> Uuid,
        enabled -> Bool,
        link_name -> Nullable<Text>,
        link_description -> Nullable<Text>,
        chassis_id -> Nullable<Text>,
        system_name -> Nullable<Text>,
        system_description -> Nullable<Text>,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        management_ip -> Nullable<Inet>,
    }
}

table! {
    tx_eq_config (id) {
        id -> Uuid,
        pre1 -> Nullable<Int4>,
        pre2 -> Nullable<Int4>,
        main -> Nullable<Int4>,
        post2 -> Nullable<Int4>,
        post1 -> Nullable<Int4>,
    }
}

table! {
    switch_port_settings_interface_config (id) {
        port_settings_id -> Uuid,
        id -> Uuid,
        interface_name -> Text,
        v6_enabled -> Bool,
        kind -> crate::enums::SwitchInterfaceKindEnum,
    }
}

table! {
    switch_vlan_interface_config (interface_config_id, vid) {
        interface_config_id -> Uuid,
        vid -> Int4,
    }
}

table! {
    switch_port_settings_route_config (port_settings_id, interface_name, dst, gw) {
        port_settings_id -> Uuid,
        interface_name -> Text,
        dst -> Inet,
        gw -> Inet,
        vid -> Nullable<Int4>,
        rib_priority -> Nullable<Int2>,
    }
}

table! {
    switch_port_settings_bgp_peer_config (id) {
        port_settings_id -> Uuid,
        bgp_config_id -> Uuid,
        interface_name -> Text,
        addr -> Nullable<Inet>,
        hold_time -> Int8,
        idle_hold_time -> Int8,
        delay_open -> Int8,
        connect_retry -> Int8,
        keepalive -> Int8,
        remote_asn -> Nullable<Int8>,
        min_ttl -> Nullable<Int2>,
        md5_auth_key -> Nullable<Text>,
        multi_exit_discriminator -> Nullable<Int8>,
        local_pref -> Nullable<Int8>,
        enforce_first_as -> Bool,
        allow_import_list_active -> Bool,
        allow_export_list_active -> Bool,
        vlan_id -> Nullable<Int4>,
        id -> Uuid,
        router_lifetime -> Int4,
        src_addr -> Nullable<Inet>,
    }
}

table! {
    switch_port_settings_bgp_peer_config_communities (id) {
        port_settings_id -> Uuid,
        interface_name -> Text,
        addr -> Nullable<Inet>,
        community -> Int8,
        id -> Uuid,
    }
}

table! {
    switch_port_settings_bgp_peer_config_allow_export (id) {
        port_settings_id -> Uuid,
        interface_name -> Text,
        addr -> Nullable<Inet>,
        prefix -> Inet,
        id -> Uuid,
    }
}

table! {
    switch_port_settings_bgp_peer_config_allow_import (id) {
        port_settings_id -> Uuid,
        interface_name -> Text,
        addr -> Nullable<Inet>,
        prefix -> Inet,
        id -> Uuid,
    }
}

table! {
    bgp_config (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        asn -> Int8,
        vrf -> Nullable<Text>,
        bgp_announce_set_id -> Uuid,
        shaper -> Nullable<Text>,
        checker -> Nullable<Text>,
        max_paths -> Int2,
    }
}

table! {
    bgp_announce_set (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
    }
}

table! {
    bgp_announcement (announce_set_id, network) {
        announce_set_id -> Uuid,
        address_lot_block_id -> Uuid,
        network -> Inet,
    }
}

table! {
    switch_port_settings_address_config (port_settings_id, address, interface_name) {
        port_settings_id -> Uuid,
        address_lot_block_id -> Uuid,
        rsvd_address_lot_block_id -> Uuid,
        address -> Inet,
        interface_name -> Text,
        vlan_id -> Nullable<Int4>,
    }
}

table! {
    address_lot (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        kind -> crate::enums::AddressLotKindEnum,
    }
}

table! {
    address_lot_block (id) {
        id -> Uuid,
        address_lot_id -> Uuid,
        first_address -> Inet,
        last_address -> Inet,
    }
}

table! {
    address_lot_rsvd_block (id) {
        id -> Uuid,
        address_lot_id -> Uuid,
        first_address -> Inet,
        last_address -> Inet,
        anycast -> Bool,
    }
}

table! {
    loopback_address (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        address_lot_block_id -> Uuid,
        rsvd_address_lot_block_id -> Uuid,
        rack_id -> Uuid,
        address -> Inet,
        anycast -> Bool,
        switch_slot -> crate::enums::SwitchSlotEnum,
    }
}

table! {
    snapshot (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        project_id -> Uuid,
        disk_id -> Uuid,
        volume_id -> Uuid,

        destination_volume_id -> Uuid,

        r#gen -> Int8,
        state -> crate::enums::SnapshotStateEnum,
        block_size -> crate::enums::BlockSizeEnum,
        size_bytes -> Int8,
    }
}

table! {
    instance (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        project_id -> Uuid,
        user_data -> Binary,
        time_state_updated -> Timestamptz,
        state_generation -> Int8,
        active_propolis_id -> Nullable<Uuid>,
        target_propolis_id -> Nullable<Uuid>,
        migration_id -> Nullable<Uuid>,
        ncpus -> Int8,
        memory -> Int8,
        hostname -> Text,
        updater_id -> Nullable<Uuid>,
        updater_gen -> Int8,
        state -> crate::enums::InstanceStateEnum,
        time_last_auto_restarted -> Nullable<Timestamptz>,
        auto_restart_policy -> Nullable<crate::enums::InstanceAutoRestartPolicyEnum>,
        auto_restart_cooldown -> Nullable<Interval>,
        boot_disk_id -> Nullable<Uuid>,
        intended_state -> crate::enums::InstanceIntendedStateEnum,
        cpu_platform -> Nullable<crate::enums::InstanceCpuPlatformEnum>,
        enable_jumbo_frames -> Bool,
        shutdown_policy_timeout -> Nullable<Interval>,
        shutdown_policy_action -> crate::enums::InstanceShutdownActionEnum,
        virtual_platform -> crate::enums::InstanceVirtualPlatformEnum,
    }
}

joinable!(instance -> vmm (active_propolis_id));

table! {
    vmm (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        instance_id -> Uuid,
        time_state_updated -> Timestamptz,
        state_generation -> Int8,
        sled_id -> Uuid,
        propolis_ip -> Inet,
        propolis_port -> Int4,
        state -> crate::enums::VmmStateEnum,
        cpu_platform -> crate::enums::VmmCpuPlatformEnum,
        failure_reason -> Nullable<crate::enums::VmmFailureReasonEnum>,
        stop_for_update_disposition_generation -> Nullable<Int8>,
        virtual_platform -> crate::enums::VmmVirtualPlatformEnum,
    }
}
joinable!(vmm -> sled (sled_id));

table! {
    sled_instance (id) {
        id -> Uuid,
        name -> Text,
        silo_name -> Text,
        project_name -> Text,
        active_sled_id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        migration_id -> Nullable<Uuid>,
        ncpus -> Int8,
        memory -> Int8,
        state -> crate::enums::VmmStateEnum,
    }
}

table! {
    affinity_group (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        project_id -> Uuid,
        policy -> crate::enums::AffinityPolicyEnum,
        failure_domain -> crate::enums::FailureDomainEnum,
    }
}

table! {
    anti_affinity_group (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        project_id -> Uuid,
        policy -> crate::enums::AffinityPolicyEnum,
        failure_domain -> crate::enums::FailureDomainEnum,
    }
}

table! {
    affinity_group_instance_membership (group_id, instance_id) {
        group_id -> Uuid,
        instance_id -> Uuid,
    }
}

table! {
    anti_affinity_group_instance_membership (group_id, instance_id) {
        group_id -> Uuid,
        instance_id -> Uuid,
    }
}

table! {
    metric_producer (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        kind -> crate::enums::ProducerKindEnum,
        ip -> Inet,
        port -> Int4,
        interval -> Float8,
        oximeter_id -> Uuid,
    }
}

table! {
    silo_quotas(silo_id) {
        silo_id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        cpus -> Int8,
        memory_bytes -> Int8,
        storage_bytes -> Int8,
    }
}

table! {
    silo_utilization(silo_id) {
        silo_id -> Uuid,
        silo_name -> Text,
        cpus_provisioned -> Int8,
        memory_provisioned -> Int8,
        storage_provisioned -> Int8,
        cpus_allocated -> Int8,
        memory_allocated -> Int8,
        storage_allocated -> Int8,
        silo_discoverable -> Bool,
    }
}

table! {
    project_utilization(project_id) {
        project_id -> Uuid,
        silo_id -> Uuid,
        cpus_provisioned -> Int8,
        memory_provisioned -> Int8,
        storage_provisioned -> Int8,
    }
}

table! {
    silo_auth_settings(silo_id) {
        silo_id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        device_token_max_ttl_seconds -> Nullable<Int8>,
        agreement_text -> Nullable<Text>,
    }
}

table! {
    system_networking_settings(singleton) {
        singleton -> Bool,
        external_jumbo_frames_opt_in_enabled -> Bool,
    }
}

table! {
    network_interface (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        kind -> crate::enums::NetworkInterfaceKindEnum,
        parent_id -> Uuid,
        vpc_id -> Uuid,
        subnet_id -> Uuid,
        mac -> Int8,
        // NOTE: This is the IPv4 address, despite the name. We kept the
        // original name of `ip` because renaming columns is not idempotent in
        // CRDB as of today.
        ip -> Nullable<Inet>,
        slot -> Int2,
        is_primary -> Bool,
        // NOTE: These are the IPv4 transit IPs specifically.
        transit_ips -> Array<Inet>,
        ipv6 -> Nullable<Inet>,
        transit_ips_v6 -> Array<Inet>,
    }
}

table! {
    instance_network_interface (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        instance_id -> Uuid,
        vpc_id -> Uuid,
        subnet_id -> Uuid,
        mac -> Int8,
        ipv4 -> Nullable<Inet>,
        ipv6 -> Nullable<Inet>,
        slot -> Int2,
        is_primary -> Bool,
        transit_ips_v4 -> Array<Inet>,
        transit_ips_v6 -> Array<Inet>,
    }
}
joinable!(instance_network_interface -> instance (instance_id));

table! {
    service_network_interface (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        service_id -> Uuid,
        vpc_id -> Uuid,
        subnet_id -> Uuid,
        mac -> Int8,
        ipv4 -> Nullable<Inet>,
        ipv6 -> Nullable<Inet>,
        slot -> Int2,
        is_primary -> Bool,
    }
}

table! {
    ip_pool (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,
        ip_version -> crate::enums::IpVersionEnum,
        pool_type -> crate::enums::IpPoolTypeEnum,
        assignment -> crate::enums::IpPoolAssignmentEnum,
    }
}

table! {
    external_service_ip_pool (service, ip_pool_id) {
        service -> crate::enums::ExternalServiceKindEnum,
        ip_pool_id -> Uuid,
    }
}

table! {
    ip_pool_resource (ip_pool_id, resource_type, resource_id) {
        ip_pool_id -> Uuid,
        resource_type -> crate::enums::IpPoolResourceTypeEnum,
        resource_id -> Uuid,
        is_default -> Bool,
        pool_type -> crate::enums::IpPoolTypeEnum,
        ip_version -> crate::enums::IpVersionEnum,
    }
}

table! {
    ip_pool_range (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        first_address -> Inet,
        last_address -> Inet,
        ip_pool_id -> Uuid,
        rcgen -> Int8,
    }
}

table! {
    nat_entry (id) {
        id -> Uuid,
        external_address -> Inet,
        first_port -> Int4,
        last_port -> Int4,
        sled_address -> Inet,
        vni -> Int4,
        mac -> Int8,
        version_added -> Int8,
        version_removed -> Nullable<Int8>,
        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
    }
}

// View used for summarizing changes to nat_entry
table! {
    nat_changes (version) {
        external_address -> Inet,
        first_port -> Int4,
        last_port -> Int4,
        sled_address -> Inet,
        vni -> Int4,
        mac -> Int8,
        version -> Int8,
        deleted -> Bool,
    }
}

// This is the sequence used for the version number
// in nat_entry.
table! {
    nat_version (last_value) {
        last_value -> Int8,
        log_cnt -> Int8,
        is_called -> Bool,
    }
}

table! {
    external_ip (id) {
        id -> Uuid,
        name -> Nullable<Text>,
        description -> Nullable<Text>,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        ip_pool_id -> Uuid,
        ip_pool_range_id -> Uuid,
        is_service -> Bool,
        parent_id -> Nullable<Uuid>,
        kind -> crate::enums::IpKindEnum,
        ip -> Inet,
        first_port -> Int4,
        last_port -> Int4,

        project_id -> Nullable<Uuid>,
        state -> crate::enums::IpAttachStateEnum,
        is_probe -> Bool,
    }
}

table! {
    floating_ip (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        ip_pool_id -> Uuid,
        ip_pool_range_id -> Uuid,
        is_service -> Bool,
        parent_id -> Nullable<Uuid>,
        ip -> Inet,
        project_id -> Uuid,
    }
}

table! {
    subnet_pool (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,
        ip_version -> crate::enums::IpVersionEnum,
    }
}

table! {
    subnet_pool_silo_link (subnet_pool_id, silo_id) {
        subnet_pool_id -> Uuid,
        silo_id -> Uuid,
        ip_version -> crate::enums::IpVersionEnum,
        is_default -> Bool,
    }
}

table! {
    subnet_pool_member (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        subnet_pool_id -> Uuid,
        subnet -> Inet,
        first_address -> Inet,
        last_address -> Inet,
        min_prefix_length -> Int2,
        max_prefix_length -> Int2,
        rcgen -> Int8,
    }
}

table! {
    external_subnet (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        subnet_pool_id -> Uuid,
        subnet_pool_member_id -> Uuid,
        project_id -> Uuid,
        subnet -> Inet,
        attach_state -> crate::enums::IpAttachStateEnum,
        instance_id -> Nullable<Uuid>,
    }
}

allow_tables_to_appear_in_same_query!(external_subnet, project);
allow_tables_to_appear_in_same_query!(external_subnet, instance);
allow_tables_to_appear_in_same_query!(external_subnet, vmm);
allow_tables_to_appear_in_same_query!(external_subnet, sled);
allow_tables_to_appear_in_same_query!(external_subnet, network_interface);
allow_tables_to_appear_in_same_query!(external_subnet, vpc);
allow_tables_to_appear_in_same_query!(external_subnet, vpc_subnet);

table! {
    silo (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        discoverable -> Bool,
        authentication_mode -> crate::enums::AuthenticationModeEnum,
        user_provision_type -> crate::enums::UserProvisionTypeEnum,

        mapped_fleet_roles -> Jsonb,

        rcgen -> Int8,

        admin_group_name -> Nullable<Text>,
    }
}

table! {
    silo_user (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        silo_id -> Uuid,
        external_id -> Nullable<Text>,
        user_provision_type -> crate::enums::UserProvisionTypeEnum,
        user_name -> Nullable<Text>,
        active -> Nullable<Bool>,
    }
}

table! {
    silo_user_password_hash (silo_user_id) {
        silo_user_id -> Uuid,
        hash -> Text,
        time_created -> Timestamptz,
    }
}

table! {
    silo_group (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        silo_id -> Uuid,
        external_id -> Nullable<Text>,
        user_provision_type -> crate::enums::UserProvisionTypeEnum,
        display_name -> Nullable<Text>,
    }
}

table! {
    silo_group_membership (silo_group_id, silo_user_id) {
        silo_group_id -> Uuid,
        silo_user_id -> Uuid,
    }
}

allow_tables_to_appear_in_same_query!(silo_user, silo_user_password_hash);
allow_tables_to_appear_in_same_query!(
    silo_group,
    silo_group_membership,
    silo_user,
);
allow_tables_to_appear_in_same_query!(silo_group, silo);
allow_tables_to_appear_in_same_query!(silo_user, silo);
allow_tables_to_appear_in_same_query!(role_assignment, silo_group_membership);
allow_tables_to_appear_in_same_query!(role_assignment, silo_user);
allow_tables_to_appear_in_same_query!(role_assignment, silo_group);

table! {
    identity_provider (silo_id, id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        silo_id -> Uuid,
        provider_type -> crate::enums::IdentityProviderTypeEnum,
    }
}

table! {
    saml_identity_provider (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        silo_id -> Uuid,

        idp_metadata_document_string -> Text,

        idp_entity_id -> Text,
        sp_client_id -> Text,
        acs_url -> Text,
        slo_url -> Text,
        technical_contact_email -> Text,
        public_cert -> Nullable<Text>,
        private_key -> Nullable<Text>,
        group_attribute_name -> Nullable<Text>,
    }
}

table! {
    ssh_key (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        silo_user_id -> Uuid,
        public_key -> Text,
    }
}

table! {
    instance_ssh_key (instance_id, ssh_key_id) {
        instance_id -> Uuid,
        ssh_key_id -> Uuid,
    }
}

table! {
    oximeter (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        ip -> Inet,
        port -> Int4,
        time_expunged -> Nullable<Timestamptz>,
    }
}

table! {
    project (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,
        silo_id -> Uuid,
    }
}

table! {
    saga (id) {
        id -> Uuid,
        creator -> Uuid,
        time_created -> Timestamptz,
        name -> Text,
        saga_dag -> Jsonb,
        saga_state -> crate::enums::SagaStateEnum,
        current_sec -> Nullable<Uuid>,
        adopt_generation -> Int8,
        adopt_time -> Timestamptz,
        abandon_time -> Nullable<Timestamptz>,
        abandon_reason -> Nullable<crate::enums::SagaAbandonReasonEnum>,
        abandon_comment -> Nullable<Text>,
    }
}

table! {
    saga_node_event (saga_id, node_id, event_type) {
        saga_id -> Uuid,
        node_id -> Int8,
        event_type -> Text,
        data -> Nullable<Jsonb>,
        event_time -> Timestamptz,
        creator -> Uuid,
    }
}

table! {
    clickhouse_policy (version) {
        version -> Int8,
        clickhouse_mode -> crate::enums::ClickhouseModeEnum,
        clickhouse_cluster_target_servers -> Int2,
        clickhouse_cluster_target_keepers -> Int2,
        time_created -> Timestamptz,
    }
}

table! {
    oximeter_read_policy (version) {
        version -> Int8,
        oximeter_read_mode -> crate::enums::OximeterReadModeEnum,
        time_created -> Timestamptz,
    }
}

table! {
    rack (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        initialized -> Bool,
        rack_subnet -> Nullable<Inet>,
    }
}

table! {
    console_session (id) {
        id -> Uuid,
        token -> Text,
        time_created -> Timestamptz,
        time_last_used -> Timestamptz,
        silo_user_id -> Uuid,
    }
}

table! {
    sled (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,

        rack_id -> Uuid,
        is_scrimlet -> Bool,
        serial_number -> Text,
        part_number -> Text,
        revision -> Int8,

        usable_hardware_threads -> Int8,
        usable_physical_ram -> Int8,
        reservoir_size -> Int8,

        ip -> Inet,
        port -> Int4,
        last_used_address -> Inet,
        sled_policy -> crate::enums::SledPolicyEnum,
        sled_state -> crate::enums::SledStateEnum,
        sled_agent_gen -> Int8,
        repo_depot_port -> Int4,
        cpu_family -> crate::enums::SledCpuFamilyEnum,
    }
}

table! {
    sled_resource_vmm (id) {
        id -> Uuid,
        sled_id -> Uuid,
        hardware_threads -> Int8,
        rss_ram -> Int8,
        reservoir_ram -> Int8,
        instance_id -> Nullable<Uuid>,
        state -> crate::enums::SledResourceVmmStateEnum,
    }
}

table! {
    sled_underlay_subnet_allocation (hw_baseboard_id, sled_id) {
        hw_baseboard_id -> Uuid,
        rack_id -> Uuid,
        sled_id -> Uuid,
        subnet_octet -> Int2,
    }
}
allow_tables_to_appear_in_same_query!(rack, sled_underlay_subnet_allocation);

table! {
    switch (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,

        rack_id -> Uuid,
        serial_number -> Text,
        part_number -> Text,
        revision -> Int8,
    }
}

table! {
    physical_disk (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,

        vendor -> Text,
        serial -> Text,
        model -> Text,

        variant -> crate::enums::PhysicalDiskKindEnum,
        sled_id -> Uuid,
        disk_policy -> crate::enums::PhysicalDiskPolicyEnum,
        disk_state -> crate::enums::PhysicalDiskStateEnum,
    }
}

table! {
    physical_disk_adoption_request (id) {
        id -> Uuid,
        vendor -> Text,
        model -> Text,
        serial -> Text,
        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
    }
}

table! {
    certificate (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        silo_id -> Uuid,
        service -> crate::enums::ServiceKindEnum,
        cert -> Binary,
        key -> Binary,
    }
}

table! {
    virtual_provisioning_collection {
        id -> Uuid,
        time_modified -> Timestamptz,
        collection_type -> Text,
        virtual_disk_bytes_provisioned -> Int8,
        cpus_provisioned -> Int8,
        ram_provisioned -> Int8,
    }
}

table! {
    virtual_provisioning_resource {
        id -> Uuid,
        time_modified -> Timestamptz,
        resource_type -> Text,
        virtual_disk_bytes_provisioned -> Int8,
        cpus_provisioned -> Int8,
        ram_provisioned -> Int8,
    }
}

allow_tables_to_appear_in_same_query! {
    virtual_provisioning_resource,
    instance
}

table! {
    zpool (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,

        sled_id -> Uuid,
        physical_disk_id -> Uuid,

        control_plane_storage_buffer -> Int8,
    }
}

allow_tables_to_appear_in_same_query! {
    zpool,
    physical_disk
}

table! {
    crucible_dataset (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,

        pool_id -> Uuid,

        ip -> Inet,
        port -> Int4,

        size_used -> Int8,

        no_provision -> Bool,
    }
}

allow_tables_to_appear_in_same_query!(zpool, crucible_dataset);

table! {
    debug_log_blueprint_planning (blueprint_id) {
        blueprint_id -> Uuid,
        debug_blob -> Jsonb,
    }
}

allow_tables_to_appear_in_same_query!(blueprint, debug_log_blueprint_planning);

table! {
    rendezvous_debug_dataset (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_tombstoned -> Nullable<Timestamptz>,
        pool_id -> Uuid,
        blueprint_id_when_created -> Uuid,
        blueprint_id_when_tombstoned -> Nullable<Uuid>,
    }
}

table! {
    rendezvous_sled_bp_availability (sled_id) {
        sled_id -> Uuid,
        bp_availability -> crate::enums::SledBpAvailabilityEnum,
        update_disposition_generation -> Nullable<Int8>,
        blueprint_id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
    }
}

table! {
    region (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,

        dataset_id -> Uuid,
        volume_id -> Uuid,

        block_size -> Int8,
        blocks_per_extent -> Int8,
        extent_count -> Int8,

        port -> Nullable<Int4>,

        read_only -> Bool,

        deleting -> Bool,

        reservation_percent -> crate::enums::RegionReservationPercentEnum,
    }
}

allow_tables_to_appear_in_same_query!(zpool, region);

table! {
    region_snapshot (dataset_id, region_id, snapshot_id) {
        dataset_id -> Uuid,
        region_id -> Uuid,
        snapshot_id -> Uuid,
        snapshot_addr -> Text,
        volume_references -> Int8,
        deleting -> Bool,
    }
}

table! {
    volume (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rcgen -> Int8,

        data -> Text,

        /*
         * During volume deletion, a serialized list of Crucible resources to
         * clean up will be written here, along with setting time_deleted.
         */
        resources_to_clean_up -> Nullable<Text>,
    }
}

table! {
    vpc (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        project_id -> Uuid,
        system_router_id -> Uuid,
        dns_name -> Text,
        vni -> Int4,
        ipv6_prefix -> Inet,
        firewall_gen -> Int8,
        subnet_gen -> Int8,
    }
}

table! {
    vpc_subnet (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        vpc_id -> Uuid,
        rcgen -> Int8,
        ipv4_block -> Inet,
        ipv6_block -> Inet,
        custom_router_id -> Nullable<Uuid>,
    }
}

table! {
    vpc_router (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        kind -> crate::enums::VpcRouterKindEnum,
        vpc_id -> Uuid,
        rcgen -> Int8,
        resolved_version -> Int8,
    }
}

table! {
    router_route (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        vpc_router_id -> Uuid,
        kind -> crate::enums::RouterRouteKindEnum,
        target -> Text,
        destination -> Text,
        vpc_subnet_id -> Nullable<Uuid>,
    }
}

table! {
    internet_gateway(id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        vpc_id -> Uuid,
        rcgen -> Int8,
        resolved_version -> Int8,
    }
}

table! {
    internet_gateway_ip_pool(id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        internet_gateway_id -> Uuid,
        ip_pool_id -> Uuid,
    }
}

table! {
    internet_gateway_ip_address(id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        internet_gateway_id -> Uuid,
        address -> Inet,
    }
}

table! {
    vpc_firewall_rule (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        vpc_id -> Uuid,
        status -> crate::enums::VpcFirewallRuleStatusEnum,
        direction -> crate::enums::VpcFirewallRuleDirectionEnum,
        targets -> Array<Text>,
        filter_hosts -> Nullable<Array<Text>>,
        filter_ports -> Nullable<Array<Text>>,
        action -> crate::enums::VpcFirewallRuleActionEnum,
        priority -> Int4,
        filter_protocols -> Nullable<Array<Text>>,
    }
}

table! {
    dns_zone (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        dns_group -> crate::enums::DnsGroupEnum,
        zone_name -> Text,
    }
}

table! {
    dns_version (dns_group, version) {
        dns_group -> crate::enums::DnsGroupEnum,
        version -> Int8,
        time_created -> Timestamptz,
        creator -> Text,
        comment -> Text,
    }
}

table! {
    dns_name (dns_zone_id, version_added, name) {
        dns_zone_id -> Uuid,
        version_added -> Int8,
        version_removed -> Nullable<Int8>,
        name -> Text,
        dns_record_data -> Jsonb,
    }
}

table! {
    user_builtin (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
    }
}

table! {
    device_auth_request (user_code) {
        user_code -> Text,
        client_id -> Uuid,
        device_code -> Text,
        time_created -> Timestamptz,
        time_expires -> Timestamptz,
        token_ttl_seconds -> Nullable<Int8>,
    }
}

table! {
    device_access_token (id) {
        id -> Uuid,
        token -> Text,
        client_id -> Uuid,
        device_code -> Text,
        silo_user_id -> Uuid,
        time_requested -> Timestamptz,
        time_created -> Timestamptz,
        time_expires -> Nullable<Timestamptz>,
    }
}

table! {
    role_assignment (
        resource_id,
        resource_type,
        role_name,
        identity_id,
        identity_type
    ) {
        resource_type -> Text,
        role_name -> Text,
        resource_id -> Uuid,
        identity_id -> Uuid,
        identity_type -> crate::enums::IdentityTypeEnum,
    }
}

table! {
    tuf_repo (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        sha256 -> Text,
        system_version -> Text,
        file_name -> Text,
        time_pruned -> Nullable<Timestamptz>,
    }
}

table! {
    tuf_repo_metadata (tuf_repo_id, key) {
        tuf_repo_id -> Uuid,
        key -> Text,
        value -> Text,
    }
}

table! {
    tuf_artifact (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        sha256 -> Text,
        generation_added -> Int8,
    }
}

table! {
    tuf_artifact_file (sha256) {
        sha256 -> Text,
        version -> Text,
        artifact_size -> Int8,
    }
}

table! {
    tuf_artifact_tag (tuf_artifact_id, key) {
        tuf_artifact_id -> Uuid,
        key -> Text,
        value -> Text,
    }
}

table! {
    tuf_repo_artifact (tuf_repo_id, tuf_artifact_id) {
        tuf_repo_id -> Uuid,
        tuf_artifact_id -> Uuid,
    }
}

allow_tables_to_appear_in_same_query!(
    tuf_artifact,
    tuf_artifact_file,
    tuf_repo_artifact
);
allow_tables_to_appear_in_same_query!(tuf_artifact_tag, tuf_repo_artifact);
joinable!(tuf_repo_artifact -> tuf_repo (tuf_repo_id));
joinable!(tuf_repo_artifact -> tuf_artifact (tuf_artifact_id));

table! {
    tuf_generation (singleton) {
        singleton -> Bool,
        generation -> Int8,
    }
}

table! {
    tuf_trust_root (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        root_role -> Jsonb,
    }
}

table! {
    target_release (generation) {
        generation -> Int8,
        time_requested -> Timestamptz,
        release_source -> crate::enums::TargetReleaseSourceEnum,
        tuf_repo_id -> Nullable<Uuid>,
    }
}

table! {
    support_bundle {
        id -> Uuid,
        time_created -> Timestamptz,
        reason_for_creation -> Text,
        reason_for_failure -> Nullable<Text>,
        state -> crate::enums::SupportBundleStateEnum,
        zpool_id -> Uuid,
        dataset_id -> Uuid,

        assigned_nexus -> Nullable<Uuid>,
        user_comment -> Nullable<Text>,
        fm_case_id -> Nullable<Uuid>,
    }
}

// Child data selection tables owned by `support_bundle`. Each table corresponds
// to a `BundleData` variant. Row existence means "include this category in the
// referenced bundle."

table! {
    support_bundle_data_selection_flags (bundle_id) {
        bundle_id -> Uuid,
        include_reconfigurator -> Bool,
        include_sled_cubby_info -> Bool,
        include_sp_dumps -> Bool,
        include_sp_components -> Bool,
    }
}

table! {
    support_bundle_data_selection_host_info (bundle_id) {
        bundle_id -> Uuid,
        all_sleds -> Bool,
        sled_ids -> Array<Uuid>,
    }
}

table! {
    support_bundle_data_selection_ereports (bundle_id) {
        bundle_id -> Uuid,
        only_serials -> Array<Text>,
        only_classes -> Array<Text>,
    }
}

table! {
    support_bundle_data_selection_time_range (bundle_id) {
        bundle_id -> Uuid,
        start_time -> Timestamptz,
        end_time -> Nullable<Timestamptz>,
    }
}

allow_tables_to_appear_in_same_query!(
    support_bundle_data_selection_flags,
    support_bundle_data_selection_host_info,
    support_bundle_data_selection_ereports,
    support_bundle_data_selection_time_range,
);

/* hardware inventory */

table! {
    hw_baseboard_id (id) {
        id -> Uuid,
        part_number -> Text,
        serial_number -> Text,
    }
}

table! {
    sw_caboose (id) {
        id -> Uuid,
        board -> Text,
        git_commit -> Text,
        name -> Text,
        version -> Text,
        sign -> Nullable<Text>,
    }
}

table! {
    sw_root_of_trust_page (id) {
        id -> Uuid,
        data_base64 -> Text,
    }
}

table! {
    inv_collection (id) {
        id -> Uuid,
        time_started -> Timestamptz,
        time_done -> Timestamptz,
        collector -> Text,
    }
}

table! {
    inv_collection_error (inv_collection_id, idx) {
        inv_collection_id -> Uuid,
        idx -> Int4,
        message -> Text,
    }
}

table! {
    inv_service_processor (inv_collection_id, hw_baseboard_id) {
        inv_collection_id -> Uuid,
        hw_baseboard_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,

        sp_type -> crate::enums::SpTypeEnum,
        sp_slot -> Int4,

        baseboard_revision -> Int8,
        hubris_archive_id -> Text,
        power_state -> crate::enums::HwPowerStateEnum,

        rack_id -> Uuid,
    }
}

table! {
    inv_root_of_trust (inv_collection_id, hw_baseboard_id) {
        inv_collection_id -> Uuid,
        hw_baseboard_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,

        slot_active -> crate::enums::HwRotSlotEnum,
        slot_boot_pref_transient -> Nullable<crate::enums::HwRotSlotEnum>,
        slot_boot_pref_persistent -> crate::enums::HwRotSlotEnum,
        slot_boot_pref_persistent_pending -> Nullable<crate::enums::HwRotSlotEnum>,
        slot_a_sha3_256 -> Nullable<Text>,
        slot_b_sha3_256 -> Nullable<Text>,
        stage0_fwid -> Nullable<Text>,
        stage0next_fwid -> Nullable<Text>,

        slot_a_error -> Nullable<crate::enums::RotImageErrorEnum>,
        slot_b_error -> Nullable<crate::enums::RotImageErrorEnum>,
        stage0_error -> Nullable<crate::enums::RotImageErrorEnum>,
        stage0next_error -> Nullable<crate::enums::RotImageErrorEnum>,
    }
}

table! {
    inv_host_phase_1_active_slot (inv_collection_id, hw_baseboard_id) {
        inv_collection_id -> Uuid,
        hw_baseboard_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,

        slot -> crate::enums::HwM2SlotEnum,
    }
}

table! {
    inv_host_phase_1_flash_hash (inv_collection_id, hw_baseboard_id, slot) {
        inv_collection_id -> Uuid,
        hw_baseboard_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,

        slot -> crate::enums::HwM2SlotEnum,
        hash -> Text,
    }
}

table! {
    inv_caboose (inv_collection_id, hw_baseboard_id, which) {
        inv_collection_id -> Uuid,
        hw_baseboard_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,

        which -> crate::enums::CabooseWhichEnum,
        sw_caboose_id -> Uuid,
    }
}

table! {
    inv_root_of_trust_page (inv_collection_id, hw_baseboard_id, which) {
        inv_collection_id -> Uuid,
        hw_baseboard_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,

        which -> crate::enums::RotPageWhichEnum,
        sw_root_of_trust_page_id -> Uuid,
    }
}

table! {
    inv_svc_enabled_not_online (inv_collection_id, sled_id, id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        id -> Uuid,
        svcs_cmd_error -> Nullable<Text>,
        time_of_status -> Timestamptz,
    }
}

table! {
    inv_svc_enabled_not_online_service (inv_collection_id, sled_id, id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        id -> Uuid,
        fmri -> Text,
        zone -> Text,
        state -> crate::enums::InvSvcEnabledNotOnlineStateEnum,
    }
}

table! {
    inv_svc_enabled_not_online_parse_error (inv_collection_id, sled_id, id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        id -> Uuid,
        error_message -> Text,
    }
}

table! {
    inv_fmd_status (inv_collection_id, sled_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        error_kind -> Nullable<crate::enums::FmdInventoryErrorKindEnum>,
        error_message -> Nullable<Text>,
    }
}

table! {
    inv_fmd_host_case (inv_collection_id, sled_id, case_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        case_id -> Uuid,
        code -> Text,
        url -> Text,
        event -> Nullable<Jsonb>,
    }
}

table! {
    inv_fmd_resource (inv_collection_id, sled_id, resource_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        resource_id -> Uuid,
        fmri -> Text,
        case_id -> Uuid,
        faulty -> Bool,
        unusable -> Bool,
        invisible -> Bool,
    }
}

table! {
    inv_power_shelf_psu (inv_collection_id, psc_baseboard_id, location) {
        inv_collection_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,
        psc_baseboard_id -> Uuid,
        location -> crate::enums::InvPsuSlotEnum,
        presence -> crate::enums::SpComponentPresenceEnum,
        hubris_device_type -> Text,
        mfr_id -> Nullable<Text>,
        mfr_model -> Nullable<Text>,
        mfr_location -> Nullable<Text>,
        mfr_revision -> Nullable<Text>,
        mfr_date -> Nullable<Text>,
        mfr_serial -> Nullable<Text>,
        vpd_error -> Nullable<Text>,
    }
}

table! {
    inv_discovered_rack (inv_collection_id, rack_id) {
        inv_collection_id -> Uuid,
        rack_id -> Uuid,

        rack_subnet -> Inet,
        join_service_ip -> Inet,
        join_service_port -> Int4,
    }
}

table! {
    inv_discovered_sled (inv_collection_id, sled_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,

        rack_id -> Uuid,

        part_number -> Text,
        serial_number -> Text,

        sled_subnet -> Inet,
        sled_agent_started -> Bool,
        last_start_error_seen -> Nullable<Text>,
    }
}

table! {
    inv_sled_agent (inv_collection_id, sled_id) {
        inv_collection_id -> Uuid,
        time_collected -> Timestamptz,
        source -> Text,
        sled_id -> Uuid,

        hw_baseboard_id -> Nullable<Uuid>,

        sled_agent_ip -> Inet,
        sled_agent_port -> Int4,
        sled_role -> crate::enums::SledRoleEnum,
        usable_hardware_threads -> Int8,
        usable_physical_ram -> Int8,
        reservoir_size -> Int8,

        ledgered_sled_config -> Nullable<Uuid>,
        reconciler_status_kind -> crate::enums::InvConfigReconcilerStatusKindEnum,
        reconciler_status_sled_config -> Nullable<Uuid>,
        reconciler_status_timestamp -> Nullable<Timestamptz>,
        reconciler_status_duration_secs -> Nullable<Float8>,

        zone_manifest_boot_disk_path -> Text,
        zone_manifest_source -> Nullable<crate::enums::InvZoneManifestSourceEnum>,
        zone_manifest_mupdate_id -> Nullable<Uuid>,
        zone_manifest_boot_disk_error -> Nullable<Text>,

        mupdate_override_boot_disk_path -> Text,
        mupdate_override_id -> Nullable<Uuid>,
        mupdate_override_boot_disk_error -> Nullable<Text>,

        cpu_family -> crate::enums::SledCpuFamilyEnum,

        measurement_manifest_boot_disk_path -> Text,
        measurement_manifest_source -> Nullable<crate::enums::InvZoneManifestSourceEnum>,
        measurement_manifest_mupdate_id -> Nullable<Uuid>,
        measurement_manifest_boot_disk_error -> Nullable<Text>,

        instance_manager_update_disposition -> Nullable<crate::enums::InvSledUpdateDispositionEnum>,
        instance_manager_num_registered_vmms -> Int8,

        rack_id -> Uuid,

        wicket_ssh_auth_effective_gen -> Nullable<Int8>,
        wicket_ssh_auth_last_error -> Nullable<Text>,
    }
}

table! {
    inv_sled_config_reconciler (inv_collection_id, sled_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,

        last_reconciled_config -> Uuid,

        boot_disk_slot -> Nullable<Int2>,
        boot_disk_error -> Nullable<Text>,

        boot_partition_a_error -> Nullable<Text>,
        boot_partition_b_error -> Nullable<Text>,

        clear_mupdate_override_boot_success -> Nullable<crate::enums::RemoveMupdateOverrideBootSuccessEnum>,
        clear_mupdate_override_boot_error -> Nullable<Text>,
        clear_mupdate_override_non_boot_message -> Nullable<Text>,
    }
}

table! {
    inv_sled_boot_partition (inv_collection_id, sled_id, boot_disk_slot) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        boot_disk_slot -> Int2,

        artifact_hash -> Text,
        artifact_size -> Int8,

        header_flags -> Int8,
        header_data_size -> Int8,
        header_image_size -> Int8,
        header_target_size -> Int8,
        header_sha256 -> Text,
        header_image_name -> Text,
    }
}

table! {
    inv_last_reconciliation_disk_result (inv_collection_id, sled_id, disk_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        disk_id -> Uuid,

        error_message -> Nullable<Text>,
    }
}

table! {
    inv_last_reconciliation_dataset_result
        (inv_collection_id, sled_id, dataset_id)
    {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        dataset_id -> Uuid,

        error_message -> Nullable<Text>,
    }
}

table! {
    inv_single_measurements
        (inv_collection_id, sled_id, path)
    {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,

        path -> Text,
        error_message -> Nullable<Text>
    }
}

table! {
    inv_last_reconciliation_orphaned_dataset
        (inv_collection_id, sled_id, pool_id, kind, zone_name)
    {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        pool_id -> Uuid,
        kind -> crate::enums::DatasetKindEnum,
        zone_name -> Text,
        reason -> Text,
        id -> Nullable<Uuid>,
        mounted -> Bool,
        available -> Int8,
        used -> Int8,
    }
}

table! {
    inv_last_reconciliation_zone_result (inv_collection_id, sled_id, zone_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        zone_id -> Uuid,

        error_message -> Nullable<Text>,
    }
}

table! {
    inv_zone_manifest_measurement (inv_collection_id, sled_id, measurement_file_name) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        measurement_file_name -> Text,
        path -> Text,
        expected_size -> Int8,
        expected_sha256 -> Text,
        error -> Nullable<Text>,
    }
}

table! {
    inv_zone_manifest_zone (inv_collection_id, sled_id, zone_file_name) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        zone_file_name -> Text,
        path -> Text,
        expected_size -> Int8,
        expected_sha256 -> Text,
        error -> Nullable<Text>,
    }
}

table! {
    inv_zone_manifest_non_boot (inv_collection_id, sled_id, non_boot_zpool_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        non_boot_zpool_id -> Uuid,
        path -> Text,
        is_valid -> Bool,
        message -> Text,
    }
}

table! {
    inv_measurement_manifest_non_boot (inv_collection_id, sled_id, non_boot_zpool_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        non_boot_zpool_id -> Uuid,
        path -> Text,
        is_valid -> Bool,
        message -> Text,
    }
}

table! {
    inv_mupdate_override_non_boot (inv_collection_id, sled_id, non_boot_zpool_id) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        non_boot_zpool_id -> Uuid,
        path -> Text,
        is_valid -> Bool,
        message -> Text,
    }
}

table! {
    inv_physical_disk (inv_collection_id, sled_id, slot) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        slot -> Int8,

        vendor -> Text,
        model -> Text,
        serial -> Text,

        variant -> crate::enums::PhysicalDiskKindEnum,

        location -> Nullable<Text>,
    }
}

table! {
    inv_nvme_disk_firmware (inv_collection_id, sled_id, slot) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,
        slot -> Int8,

        number_of_slots -> Int2,
        active_slot -> Int2,
        next_active_slot -> Nullable<Int2>,
        slot1_is_read_only -> Bool,
        slot_firmware_versions -> Array<Nullable<Text>>,
    }
}

table! {
    inv_zpool (inv_collection_id, sled_id, id) {
        inv_collection_id -> Uuid,
        time_collected -> Timestamptz,
        id -> Uuid,
        sled_id -> Uuid,
        total_size -> Int8,
        health -> crate::enums::InvZpoolHealthEnum,
    }
}

allow_tables_to_appear_in_same_query!(zpool, inv_zpool);
allow_tables_to_appear_in_same_query!(inv_zpool, physical_disk);

table! {
    inv_dataset (inv_collection_id, sled_id, name) {
        inv_collection_id -> Uuid,
        sled_id -> Uuid,

        id -> Nullable<Uuid>,
        name -> Text,
        available -> Int8,
        used -> Int8,
        quota -> Nullable<Int8>,
        reservation -> Nullable<Int8>,
        compression -> Text,
    }
}

table! {
    inv_omicron_sled_config (inv_collection_id, id) {
        inv_collection_id -> Uuid,
        id -> Uuid,

        generation -> Int8,
        remove_mupdate_override -> Nullable<Uuid>,
        host_phase_2_desired_slot_a -> Nullable<Text>,
        host_phase_2_desired_slot_b -> Nullable<Text>,
        measurements -> Nullable<Array<Text>>,
        update_disposition -> crate::enums::InvSledUpdateDispositionEnum,
        wicket_ssh_auth_generation -> Int8,
    }
}

table! {
    inv_omicron_sled_config_zone (inv_collection_id, sled_config_id, id) {
        inv_collection_id -> Uuid,
        sled_config_id -> Uuid,

        id -> Uuid,
        zone_type -> crate::enums::ZoneTypeEnum,

        primary_service_ip -> Inet,
        primary_service_port -> Int4,
        second_service_ip -> Nullable<Inet>,
        second_service_port -> Nullable<Int4>,
        dataset_zpool_name -> Nullable<Text>,
        nic_id -> Nullable<Uuid>,
        dns_gz_address -> Nullable<Inet>,
        dns_gz_address_index -> Nullable<Int8>,
        ntp_ntp_servers -> Nullable<Array<Text>>,
        ntp_dns_servers -> Nullable<Array<Inet>>,
        ntp_domain -> Nullable<Text>,
        nexus_external_tls -> Nullable<Bool>,
        nexus_external_dns_servers -> Nullable<Array<Inet>>,
        filesystem_pool -> Nullable<Uuid>,

        image_source -> crate::enums::InvZoneImageSourceEnum,
        image_artifact_sha256 -> Nullable<Text>,

        nexus_lockstep_port -> Nullable<Int4>,
    }
}

table! {
    inv_omicron_sled_config_zone_external_ip (inv_collection_id, sled_config_id, zone_id, ip) {
        inv_collection_id -> Uuid,
        sled_config_id -> Uuid,
        zone_id -> Uuid,
        ip -> Inet,
        port -> Nullable<Int4>,
        snat_first_port -> Nullable<Int4>,
        snat_last_port -> Nullable<Int4>,
    }
}

table! {
    inv_omicron_sled_config_zone_nic (inv_collection_id, sled_config_id, id) {
        inv_collection_id -> Uuid,
        sled_config_id -> Uuid,
        id -> Uuid,
        name -> Text,
        // NOTE: `ip` and `subnet` hold the IPv4 address and subnet, despite
        // the names. We kept the original names because renaming columns is
        // not idempotent in CRDB as of today.
        ip -> Nullable<Inet>,
        mac -> Int8,
        subnet -> Nullable<Inet>,
        vni -> Int8,
        is_primary -> Bool,
        slot -> Int2,
        ipv6 -> Nullable<Inet>,
        ipv6_subnet -> Nullable<Inet>,
    }
}

table! {
    inv_omicron_sled_config_dataset (inv_collection_id, sled_config_id, id) {
        inv_collection_id -> Uuid,
        sled_config_id -> Uuid,
        id -> Uuid,

        pool_id -> Uuid,
        kind -> crate::enums::DatasetKindEnum,
        zone_name -> Nullable<Text>,

        quota -> Nullable<Int8>,
        reservation -> Nullable<Int8>,
        compression -> Text,
    }
}

table! {
    inv_omicron_sled_config_disk (inv_collection_id, sled_config_id, id) {
        inv_collection_id -> Uuid,
        sled_config_id -> Uuid,
        id -> Uuid,

        vendor -> Text,
        serial -> Text,
        model -> Text,

        pool_id -> Uuid,
    }
}

table! {
    inv_clickhouse_keeper_membership (inv_collection_id, queried_keeper_id) {
        inv_collection_id -> Uuid,
        queried_keeper_id -> Int8,
        leader_committed_log_index -> Int8,
        raft_config -> Array<Int8>,
    }
}

table! {
    reconfigurator_config (version) {
        version -> Int8,
        planner_enabled -> Bool,
        time_modified -> Timestamptz,
        tuf_repo_pruner_enabled -> Bool,
        disruption_policy -> crate::enums::ReconfiguratorDisruptionPolicyEnum,
        blueprint_pruner_enabled -> Bool,
        blueprint_pruner_nkeep -> Int8,
        sled_update_reboot_policy -> crate::enums::SledUpdateRebootPolicyEnum,
    }
}

table! {
    inv_cockroachdb_status (inv_collection_id, node_id) {
        inv_collection_id -> Uuid,
        node_id -> Text,
        ranges_underreplicated -> Nullable<Int8>,
        liveness_live_nodes -> Nullable<Int8>,
    }
}

table! {
    inv_ntp_timesync (inv_collection_id, zone_id) {
        inv_collection_id -> Uuid,
        zone_id -> Uuid,
        synced -> Bool,
    }
}

table! {
    inv_internal_dns (inv_collection_id, zone_id) {
        inv_collection_id -> Uuid,
        zone_id -> Uuid,
        generation -> Int8,
    }
}

/* blueprints */

table! {
    blueprint (id) {
        id -> Uuid,

        parent_blueprint_id -> Nullable<Uuid>,

        time_created -> Timestamptz,
        creator -> Text,
        comment -> Text,

        internal_dns_version -> Int8,
        external_dns_version -> Int8,
        cockroachdb_fingerprint -> Text,

        cockroachdb_setting_preserve_downgrade -> Nullable<Text>,

        target_release_minimum_generation -> Int8,

        nexus_generation -> Int8,

        source -> crate::enums::BpSourceEnum,

        external_networking_generation -> Int8,

        reflects_collection_id -> Nullable<Uuid>,
        reflects_collection_time_started -> Nullable<Timestamptz>,
        reflects_collection_time_done -> Nullable<Timestamptz>,
    }
}

table! {
    bp_target (version) {
        version -> Int8,

        blueprint_id -> Uuid,

        enabled -> Bool,
        time_made_target -> Timestamptz,
    }
}

table! {
    bp_sled_metadata (blueprint_id, sled_id) {
        blueprint_id -> Uuid,
        sled_id -> Uuid,

        sled_state -> crate::enums::SledStateEnum,
        sled_agent_generation -> Int8,
        remove_mupdate_override -> Nullable<Uuid>,

        host_phase_2_desired_slot_a -> Nullable<Text>,
        host_phase_2_desired_slot_b -> Nullable<Text>,

        subnet -> Inet,
        last_allocated_ip_subnet_offset -> Int4,
        measurements -> crate::enums::BpSledMeasurementsEnum,
        update_disposition_generation -> Int8,
        update_availability -> crate::enums::SledUpdateAvailabilityEnum,
        update_disruption_policy -> Nullable<crate::enums::ReconfiguratorDisruptionPolicyEnum>,
        wicket_ssh_auth_generation -> Int8,
    }
}

allow_tables_to_appear_in_same_query!(bp_sled_metadata, tuf_artifact_file);

table! {
    bp_omicron_physical_disk (blueprint_id, id) {
        blueprint_id -> Uuid,
        sled_id -> Uuid,

        vendor -> Text,
        serial -> Text,
        model -> Text,

        id -> Uuid,
        pool_id -> Uuid,

        disposition -> crate::enums::BpPhysicalDiskDispositionEnum,
        disposition_expunged_as_of_generation -> Nullable<Int8>,
        disposition_expunged_ready_for_cleanup -> Bool,
    }
}

table! {
    bp_omicron_dataset (blueprint_id, id) {
        blueprint_id -> Uuid,
        sled_id -> Uuid,
        id -> Uuid,

        disposition -> crate::enums::BpDatasetDispositionEnum,

        pool_id -> Uuid,
        kind -> crate::enums::DatasetKindEnum,
        zone_name -> Nullable<Text>,
        ip -> Nullable<Inet>,
        port -> Nullable<Int4>,

        quota -> Nullable<Int8>,
        reservation -> Nullable<Int8>,
        compression -> Text,
    }
}

table! {
    bp_single_measurements (blueprint_id, sled_id, image_artifact_sha256) {
        blueprint_id -> Uuid,
        sled_id -> Uuid,

        image_artifact_sha256 -> Text,
    }
}

allow_tables_to_appear_in_same_query!(
    bp_single_measurements,
    tuf_artifact_file
);

table! {
    bp_omicron_zone (blueprint_id, id) {
        blueprint_id -> Uuid,
        sled_id -> Uuid,

        id -> Uuid,
        zone_type -> crate::enums::ZoneTypeEnum,

        primary_service_ip -> Inet,
        primary_service_port -> Int4,
        second_service_ip -> Nullable<Inet>,
        second_service_port -> Nullable<Int4>,
        dataset_zpool_name -> Nullable<Text>,
        bp_nic_id -> Nullable<Uuid>,
        dns_gz_address -> Nullable<Inet>,
        dns_gz_address_index -> Nullable<Int8>,
        ntp_ntp_servers -> Nullable<Array<Text>>,
        ntp_dns_servers -> Nullable<Array<Inet>>,
        ntp_domain -> Nullable<Text>,
        nexus_external_tls -> Nullable<Bool>,
        nexus_external_dns_servers -> Nullable<Array<Inet>>,
        filesystem_pool -> Uuid,
        disposition -> crate::enums::BpZoneDispositionEnum,
        disposition_expunged_as_of_generation -> Nullable<Int8>,
        disposition_expunged_ready_for_cleanup -> Bool,
        image_source -> crate::enums::BpZoneImageSourceEnum,
        image_artifact_sha256 -> Nullable<Text>,
        nexus_generation -> Nullable<Int8>,
        nexus_lockstep_port -> Nullable<Int4>,
    }
}

allow_tables_to_appear_in_same_query!(bp_omicron_zone, tuf_artifact_file);

table! {
    bp_omicron_zone_nic (blueprint_id, id) {
        blueprint_id -> Uuid,
        id -> Uuid,
        name -> Text,
        // NOTE: `ip` and `subnet` hold the IPv4 address and subnet, despite
        // the names. We kept the original names because renaming columns is
        // not idempotent in CRDB as of today.
        ip -> Nullable<Inet>,
        mac -> Int8,
        subnet -> Nullable<Inet>,
        vni -> Int8,
        is_primary -> Bool,
        slot -> Int2,
        ipv6 -> Nullable<Inet>,
        ipv6_subnet -> Nullable<Inet>,
    }
}

table! {
    bp_omicron_zone_external_ip (blueprint_id, zone_id, external_ip_id) {
        blueprint_id -> Uuid,
        zone_id -> Uuid,
        external_ip_id -> Uuid,
        ip -> Inet,
        port -> Nullable<Int4>,
        snat_first_port -> Nullable<Int4>,
        snat_last_port -> Nullable<Int4>,
    }
}

table! {
    bp_clickhouse_cluster_config (blueprint_id) {
        blueprint_id -> Uuid,
        generation -> Int8,
        max_used_server_id -> Int8,
        max_used_keeper_id -> Int8,
        cluster_name -> Text,
        cluster_secret -> Text,
        highest_seen_keeper_leader_committed_log_index -> Int8,
    }
}

table! {
    bp_clickhouse_keeper_zone_id_to_node_id (blueprint_id, omicron_zone_id, keeper_id) {
        blueprint_id -> Uuid,
        omicron_zone_id -> Uuid,
        keeper_id -> Int8,
    }
}

table! {
    bp_clickhouse_server_zone_id_to_node_id (blueprint_id, omicron_zone_id, server_id) {
        blueprint_id -> Uuid,
        omicron_zone_id -> Uuid,
        server_id -> Int8,
    }
}

table! {
    cockroachdb_zone_id_to_node_id (omicron_zone_id, crdb_node_id) {
        omicron_zone_id -> Uuid,
        crdb_node_id -> Text,
    }
}

table! {
    bp_oximeter_read_policy (blueprint_id) {
        blueprint_id -> Uuid,
        version -> Int8,
        oximeter_read_mode -> crate::enums::OximeterReadModeEnum,
    }
}

table! {
    bp_pending_mgs_update_rot_bootloader (blueprint_id, hw_baseboard_id) {
        blueprint_id -> Uuid,
        hw_baseboard_id -> Uuid,
        sp_type -> crate::enums::SpTypeEnum,
        sp_slot -> Int4,
        artifact_sha256 -> Text,
        artifact_version -> Text,
        expected_stage0_version -> Text,
        expected_stage0_next_version -> Nullable<Text>,
    }
}

table! {
    bp_pending_mgs_update_sp (blueprint_id, hw_baseboard_id) {
        blueprint_id -> Uuid,
        hw_baseboard_id -> Uuid,
        sp_type -> crate::enums::SpTypeEnum,
        sp_slot -> Int4,
        artifact_sha256 -> Text,
        artifact_version -> Text,
        expected_active_version -> Text,
        expected_inactive_version -> Nullable<Text>,
    }
}

table! {
    bp_pending_mgs_update_rot (blueprint_id, hw_baseboard_id) {
        blueprint_id -> Uuid,
        hw_baseboard_id -> Uuid,
        sp_type -> crate::enums::SpTypeEnum,
        sp_slot -> Int4,
        artifact_sha256 -> Text,
        artifact_version -> Text,
        expected_active_slot -> crate::enums::HwRotSlotEnum,
        expected_active_version -> Text,
        expected_inactive_version -> Nullable<Text>,
        expected_persistent_boot_preference -> crate::enums::HwRotSlotEnum,
        expected_pending_persistent_boot_preference -> Nullable<crate::enums::HwRotSlotEnum>,
        expected_transient_boot_preference -> Nullable<crate::enums::HwRotSlotEnum>,
    }
}

table! {
    bp_pending_mgs_update_host_phase_1 (blueprint_id, hw_baseboard_id) {
        blueprint_id -> Uuid,
        hw_baseboard_id -> Uuid,
        sp_type -> crate::enums::SpTypeEnum,
        sp_slot -> Int4,
        artifact_sha256 -> Text,
        artifact_version -> Text,
        expected_active_phase_1_slot -> crate::enums::HwM2SlotEnum,
        expected_boot_disk -> crate::enums::HwM2SlotEnum,
        expected_active_phase_1_hash -> Text,
        expected_active_phase_2_hash -> Text,
        expected_inactive_phase_1_hash -> Text,
        expected_inactive_phase_2_hash -> Text,
        sled_agent_ip -> Inet,
        sled_agent_port -> Int4,
    }
}

table! {
    bootstore_keys (rack_id, key) {
        key -> Text,
        generation -> Int8,
        rack_id -> Uuid,
    }
}

table! {
    bootstore_config (rack_id, key, generation) {
        key -> Text,
        generation -> Int8,
        data -> Jsonb,
        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rack_id -> Uuid,
    }
}

table! {
    bfd_session (id) {
        id -> Uuid,
        local -> Nullable<Inet>,
        remote -> Inet,
        detection_threshold -> Int8,
        required_rx -> Int8,
        mode -> crate::enums::BfdModeEnum,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        switch_slot -> crate::enums::SwitchSlotEnum,
    }
}

table! {
    probe (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        project_id -> Uuid,
        sled -> Uuid,
    }
}

table! {
    upstairs_repair_notification (repair_id, upstairs_id, session_id, region_id, notification_type) {
        time -> Timestamptz,

        repair_id -> Uuid,
        repair_type -> crate::enums::UpstairsRepairTypeEnum,
        upstairs_id -> Uuid,
        session_id -> Uuid,

        region_id -> Uuid,
        target_ip -> Inet,
        target_port -> Int4,

        notification_type -> crate::enums::UpstairsRepairNotificationTypeEnum,
    }
}

table! {
    upstairs_repair_progress (repair_id, time, current_item, total_items) {
        repair_id -> Uuid,
        time -> Timestamptz,
        current_item -> Int8,
        total_items -> Int8,
    }
}

table! {
    downstairs_client_stop_request_notification (time, upstairs_id, downstairs_id, reason) {
        time -> Timestamptz,
        upstairs_id -> Uuid,
        downstairs_id -> Uuid,
        reason -> crate::enums::DownstairsClientStopRequestReasonEnum,
    }
}

table! {
    downstairs_client_stopped_notification (time, upstairs_id, downstairs_id, reason) {
        time -> Timestamptz,
        upstairs_id -> Uuid,
        downstairs_id -> Uuid,
        reason -> crate::enums::DownstairsClientStoppedReasonEnum,
    }
}

table! {
    allow_list (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        allowed_ips -> Nullable<Array<Inet>>,
    }
}

table! {
    region_replacement (id) {
        id -> Uuid,
        request_time -> Timestamptz,
        old_region_id -> Uuid,
        volume_id -> Uuid,
        old_region_volume_id -> Nullable<Uuid>,
        new_region_id -> Nullable<Uuid>,
        replacement_state -> crate::enums::RegionReplacementStateEnum,
        operating_saga_id -> Nullable<Uuid>,
    }
}

table! {
    volume_repair (volume_id) {
        volume_id -> Uuid,
        repair_id -> Uuid,
    }
}

table! {
    region_replacement_step (replacement_id, step_time, step_type) {
        replacement_id -> Uuid,
        step_time -> Timestamptz,
        step_type -> crate::enums::RegionReplacementStepTypeEnum,

        step_associated_instance_id -> Nullable<Uuid>,
        step_associated_vmm_id -> Nullable<Uuid>,

        step_associated_pantry_ip -> Nullable<Inet>,
        step_associated_pantry_port -> Nullable<Int4>,
        step_associated_pantry_job_id -> Nullable<Uuid>,
    }
}

table! {
    region_snapshot_replacement (id) {
        id -> Uuid,
        request_time -> Timestamptz,
        old_dataset_id -> Nullable<Uuid>,
        old_region_id -> Uuid,
        old_snapshot_id -> Nullable<Uuid>,
        old_snapshot_volume_id -> Nullable<Uuid>,
        new_region_id -> Nullable<Uuid>,
        replacement_state -> crate::enums::RegionSnapshotReplacementStateEnum,
        operating_saga_id -> Nullable<Uuid>,
        new_region_volume_id -> Nullable<Uuid>,
        replacement_type -> crate::enums::ReadOnlyTargetReplacementTypeEnum,
    }
}

allow_tables_to_appear_in_same_query!(zpool, region_snapshot);

table! {
    region_snapshot_replacement_step (id) {
        id -> Uuid,
        request_id -> Uuid,
        request_time -> Timestamptz,
        volume_id -> Uuid,
        old_snapshot_volume_id -> Nullable<Uuid>,
        replacement_state -> crate::enums::RegionSnapshotReplacementStepStateEnum,
        operating_saga_id -> Nullable<Uuid>,
    }
}

allow_tables_to_appear_in_same_query!(
    region_snapshot_replacement,
    region_snapshot_replacement_step,
    volume
);

table! {
    db_metadata (singleton) {
        singleton -> Bool,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        version -> Text,
        target_version -> Nullable<Text>,
    }
}

table! {
    db_metadata_nexus (nexus_id) {
        nexus_id -> Uuid,
        last_drained_blueprint_id -> Nullable<Uuid>,
        state -> crate::enums::DbMetadataNexusStateEnum,
    }
}

table! {
    migration (id) {
        id -> Uuid,
        instance_id -> Uuid,
        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        source_state -> crate::enums::MigrationStateEnum,
        source_propolis_id -> Uuid,
        source_gen -> Int8,
        time_source_updated -> Nullable<Timestamptz>,
        target_state -> crate::enums::MigrationStateEnum,
        target_propolis_id -> Uuid,
        target_gen -> Int8,
        time_target_updated -> Nullable<Timestamptz>,
    }
}

allow_tables_to_appear_in_same_query!(instance, migration);
allow_tables_to_appear_in_same_query!(migration, vmm);
allow_tables_to_appear_in_same_query!(vmm, rendezvous_sled_bp_availability);
joinable!(instance -> migration (migration_id));

allow_tables_to_appear_in_same_query!(subnet_pool, subnet_pool_silo_link, silo);
joinable!(subnet_pool_silo_link -> subnet_pool (subnet_pool_id));
joinable!(subnet_pool_silo_link -> silo (silo_id));

allow_tables_to_appear_in_same_query!(
    ip_pool_range,
    ip_pool,
    ip_pool_resource,
    silo
);
joinable!(ip_pool_range -> ip_pool (ip_pool_id));
joinable!(ip_pool_resource -> ip_pool (ip_pool_id));

allow_tables_to_appear_in_same_query!(inv_collection, inv_collection_error);
joinable!(inv_collection_error -> inv_collection (inv_collection_id));
allow_tables_to_appear_in_same_query!(hw_baseboard_id, sw_caboose, inv_caboose);
allow_tables_to_appear_in_same_query!(
    hw_baseboard_id,
    sw_root_of_trust_page,
    inv_root_of_trust_page
);
allow_tables_to_appear_in_same_query!(hw_baseboard_id, inv_sled_agent,);

allow_tables_to_appear_in_same_query!(
    anti_affinity_group,
    anti_affinity_group_instance_membership,
    affinity_group,
    affinity_group_instance_membership,
    bp_omicron_zone,
    bp_target,
    bp_single_measurements,
    rendezvous_debug_dataset,
    crucible_dataset,
    disk,
    image,
    project_image,
    silo_image,
    instance,
    metric_producer,
    network_interface,
    instance_network_interface,
    inv_physical_disk,
    inv_nvme_disk_firmware,
    physical_disk_adoption_request,
    service_network_interface,
    oximeter,
    physical_disk,
    project,
    rack,
    region,
    region_snapshot,
    saga,
    saga_node_event,
    silo,
    identity_provider,
    console_session,
    sled,
    sled_resource_vmm,
    support_bundle,
    router_route,
    vmm,
    volume,
    vpc,
    vpc_subnet,
    vpc_router,
    vpc_firewall_rule,
    user_builtin,
    role_assignment,
    probe,
    internet_gateway,
    internet_gateway_ip_pool,
    internet_gateway_ip_address,
);

allow_tables_to_appear_in_same_query!(dns_zone, dns_version, dns_name);

// used for query to check whether an IP pool association has any allocated IPs before deleting
allow_tables_to_appear_in_same_query!(external_ip, instance);
allow_tables_to_appear_in_same_query!(external_ip, project);
allow_tables_to_appear_in_same_query!(external_ip, ip_pool_resource);
allow_tables_to_appear_in_same_query!(external_ip, vmm);
allow_tables_to_appear_in_same_query!(external_ip, network_interface);
allow_tables_to_appear_in_same_query!(
    external_ip,
    inv_omicron_sled_config_zone
);
allow_tables_to_appear_in_same_query!(
    external_ip,
    inv_omicron_sled_config_zone_nic
);
allow_tables_to_appear_in_same_query!(
    inv_omicron_sled_config_zone,
    inv_omicron_sled_config_zone_nic
);
allow_tables_to_appear_in_same_query!(
    network_interface,
    inv_omicron_sled_config_zone
);
allow_tables_to_appear_in_same_query!(
    network_interface,
    inv_omicron_sled_config_zone_nic
);
allow_tables_to_appear_in_same_query!(network_interface, inv_collection);
allow_tables_to_appear_in_same_query!(
    inv_omicron_sled_config_zone,
    inv_collection
);
allow_tables_to_appear_in_same_query!(
    inv_omicron_sled_config_zone_nic,
    inv_collection
);
allow_tables_to_appear_in_same_query!(external_ip, inv_collection);
allow_tables_to_appear_in_same_query!(external_ip, internet_gateway);
allow_tables_to_appear_in_same_query!(external_ip, internet_gateway_ip_pool);
allow_tables_to_appear_in_same_query!(external_ip, internet_gateway_ip_address);

allow_tables_to_appear_in_same_query!(
    switch_port,
    switch_port_settings_route_config
);

allow_tables_to_appear_in_same_query!(
    switch_port,
    switch_port_settings_bgp_peer_config,
    bgp_config
);

allow_tables_to_appear_in_same_query!(
    address_lot,
    address_lot_block,
    switch_port_settings,
);

allow_tables_to_appear_in_same_query!(disk, virtual_provisioning_resource);

allow_tables_to_appear_in_same_query!(volume, virtual_provisioning_resource);

allow_tables_to_appear_in_same_query!(ssh_key, instance_ssh_key, instance);
joinable!(instance_ssh_key -> ssh_key (ssh_key_id));
joinable!(instance_ssh_key -> instance (instance_id));

allow_tables_to_appear_in_same_query!(sled, sled_instance);

joinable!(network_interface -> probe (parent_id));
allow_tables_to_appear_in_same_query!(probe, external_ip);
allow_tables_to_appear_in_same_query!(external_ip, vpc_subnet);
allow_tables_to_appear_in_same_query!(external_ip, vpc);

table! {
    volume_resource_usage (usage_id) {
        usage_id -> Uuid,

        volume_id -> Uuid,

        usage_type -> crate::enums::VolumeResourceUsageTypeEnum,

        region_id -> Nullable<Uuid>,

        region_snapshot_dataset_id -> Nullable<Uuid>,
        region_snapshot_region_id -> Nullable<Uuid>,
        region_snapshot_snapshot_id -> Nullable<Uuid>,
    }
}

table! {
    alert_receiver (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        secret_gen -> Int8,
        subscription_gen -> Int8,
        endpoint -> Text,
    }
}

table! {
    webhook_secret (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        rx_id -> Uuid,
        secret -> Text,
    }
}

table! {
    alert_subscription (rx_id, alert_class) {
        rx_id -> Uuid,
        alert_class -> crate::enums::AlertClassEnum,
        glob -> Nullable<Text>,
        time_created -> Timestamptz,
    }
}

table! {
    alert_glob (rx_id, glob) {
        rx_id -> Uuid,
        glob -> Text,
        regex -> Text,
        time_created -> Timestamptz,
        schema_version -> Nullable<Text>,
    }
}

allow_tables_to_appear_in_same_query!(
    alert_receiver,
    webhook_secret,
    alert_subscription,
    alert_glob,
    alert,
);
joinable!(alert_subscription -> alert_receiver (rx_id));
joinable!(webhook_secret -> alert_receiver (rx_id));
joinable!(alert_glob -> alert_receiver (rx_id));

table! {
    alert (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        alert_class -> crate::enums::AlertClassEnum,
        payload -> Jsonb,
        time_dispatched -> Nullable<Timestamptz>,
        num_dispatched -> Int8,
        case_id -> Nullable<Uuid>,
        alert_version -> Int8,
    }
}

table! {
    webhook_delivery (id) {
        id -> Uuid,
        alert_id -> Uuid,
        rx_id -> Uuid,
        triggered_by -> crate::enums::AlertDeliveryTriggerEnum,
        attempts -> Int2,
        time_created -> Timestamptz,
        time_completed -> Nullable<Timestamptz>,
        state -> crate::enums::AlertDeliveryStateEnum,
        deliverator_id -> Nullable<Uuid>,
        time_leased -> Nullable<Timestamptz>,
    }
}

allow_tables_to_appear_in_same_query!(alert_receiver, webhook_delivery);
joinable!(webhook_delivery -> alert_receiver (rx_id));
allow_tables_to_appear_in_same_query!(webhook_delivery, alert);
allow_tables_to_appear_in_same_query!(webhook_delivery_attempt, alert);
joinable!(webhook_delivery -> alert (alert_id));

table! {
    webhook_delivery_attempt (id) {
        id -> Uuid,
        delivery_id -> Uuid,
        attempt -> Int2,
        rx_id -> Uuid,
        result -> crate::enums::WebhookDeliveryAttemptResultEnum,
        response_status -> Nullable<Int4>,
        response_duration -> Nullable<Interval>,
        time_created -> Timestamptz,
        deliverator_id -> Uuid,
        unreachable_reason -> Nullable<Text>,
    }
}

allow_tables_to_appear_in_same_query!(
    webhook_delivery,
    webhook_delivery_attempt
);
joinable!(webhook_delivery_attempt -> webhook_delivery (delivery_id));

table! {
    ereport (restart_id, ena) {
        restart_id -> Uuid,
        ena -> Int8,
        time_deleted -> Nullable<Timestamptz>,
        time_collected -> Timestamptz,
        collector_id -> Uuid,

        part_number -> Nullable<Text>,
        serial_number -> Nullable<Text>,

        class -> Nullable<Text>,
        report -> Jsonb,

        reporter -> crate::enums::EreporterTypeEnum,
        sled_id -> Nullable<Uuid>,
        slot_type -> crate::enums::SpTypeEnum,
        slot -> Nullable<Int4>,

        marked_seen_in -> Nullable<Uuid>,
    }
}

table! {
    ereporter_restart (id) {
        id -> Uuid,
        time_first_seen -> Timestamptz,
        reporter -> crate::enums::EreporterTypeEnum,
        slot_type -> crate::enums::SpTypeEnum,
        slot -> Nullable<Int4>,
        rack_id -> Uuid,
        time_latest_ereport_received -> Timestamptz,
    }
}

table! {
    user_data_export (id) {
        id -> Uuid,

        state -> crate::enums::UserDataExportStateEnum,
        operating_saga_id -> Nullable<Uuid>,
        generation -> Int8,

        resource_id -> Uuid,
        resource_type -> crate::enums::UserDataExportResourceTypeEnum,
        resource_deleted -> Bool,

        pantry_ip -> Nullable<Inet>,
        pantry_port -> Nullable<Int4>,
        volume_id -> Nullable<Uuid>,
    }
}

table! {
    multicast_group (id) {
        id -> Uuid,
        name -> Text,
        description -> Text,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        vni -> Int4,
        ip_pool_id -> Uuid,
        ip_pool_range_id -> Uuid,
        multicast_ip -> Inet,
        underlay_group_id -> Nullable<Uuid>,
        tag -> Nullable<Text>,
        version_added -> Int8,
        version_removed -> Nullable<Int8>,
        underlay_salt -> Nullable<Int2>,
        state -> crate::enums::MulticastGroupStateEnum,
    }
}

table! {
    multicast_group_member (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        external_group_id -> Uuid,
        parent_id -> Uuid,
        sled_id -> Nullable<Uuid>,
        state -> crate::enums::MulticastGroupMemberStateEnum,
        version_added -> Int8,
        version_removed -> Nullable<Int8>,
        multicast_ip -> Inet,
        source_ips -> Array<Inet>,
        parent_kind -> crate::enums::MulticastGroupMemberParentKindEnum,
    }
}

table! {
    underlay_multicast_group (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        multicast_ip -> Inet,
        tag -> Nullable<Text>,
        version_added -> Int8,
        version_removed -> Nullable<Int8>,
    }
}

// Allow multicast tables to appear together for NOT EXISTS subqueries
allow_tables_to_appear_in_same_query!(multicast_group, multicast_group_member);

allow_tables_to_appear_in_same_query!(user_data_export, snapshot, image);

table! {
    audit_log (id) {
        id -> Uuid,
        time_started -> Timestamptz,
        request_id -> Text,
        request_uri -> Text,
        operation_id -> Text,
        source_ip -> Inet,
        user_agent -> Nullable<Text>,
        actor_id -> Nullable<Uuid>,
        actor_silo_id -> Nullable<Uuid>,
        actor_kind -> crate::enums::AuditLogActorKindEnum,
        time_completed -> Nullable<Timestamptz>,
        http_status_code -> Nullable<Int4>, // SqlU16
        error_code -> Nullable<Text>,
        error_message -> Nullable<Text>,
        result_kind -> Nullable<crate::enums::AuditLogResultKindEnum>,
        auth_method -> Nullable<crate::enums::AuditLogAuthMethodEnum>,
        credential_id -> Nullable<Uuid>,
    }
}

table! {
    audit_log_complete (id) {
        id -> Uuid,
        time_started -> Timestamptz,
        request_id -> Text,
        request_uri -> Text,
        operation_id -> Text,
        source_ip -> Inet,
        user_agent -> Nullable<Text>,
        actor_id -> Nullable<Uuid>,
        actor_silo_id -> Nullable<Uuid>,
        actor_kind -> crate::enums::AuditLogActorKindEnum,
        time_completed -> Timestamptz,
        http_status_code -> Nullable<Int4>, // SqlU16
        error_code -> Nullable<Text>,
        error_message -> Nullable<Text>,
        result_kind -> crate::enums::AuditLogResultKindEnum,
        auth_method -> Nullable<crate::enums::AuditLogAuthMethodEnum>,
        credential_id -> Nullable<Uuid>,
    }
}

table! {
    scim_client_bearer_token (id) {
        id -> Uuid,

        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        time_expires -> Nullable<Timestamptz>,

        silo_id -> Uuid,

        bearer_token -> Text,
    }
}

table! {
    rendezvous_local_storage_dataset (id) {
        id -> Uuid,

        time_created -> Timestamptz,
        time_tombstoned -> Nullable<Timestamptz>,

        blueprint_id_when_created -> Uuid,
        blueprint_id_when_tombstoned -> Nullable<Uuid>,

        pool_id -> Uuid,

        size_used -> Int8,

        no_provision -> Bool,
    }
}

allow_tables_to_appear_in_same_query!(zpool, rendezvous_local_storage_dataset);
allow_tables_to_appear_in_same_query!(
    physical_disk,
    rendezvous_local_storage_dataset
);

table! {
    rendezvous_local_storage_unencrypted_dataset (id) {
        id -> Uuid,

        time_created -> Timestamptz,
        time_tombstoned -> Nullable<Timestamptz>,

        blueprint_id_when_created -> Uuid,
        blueprint_id_when_tombstoned -> Nullable<Uuid>,

        pool_id -> Uuid,

        size_used -> Int8,

        no_provision -> Bool,
    }
}

allow_tables_to_appear_in_same_query!(
    zpool,
    rendezvous_local_storage_unencrypted_dataset
);
allow_tables_to_appear_in_same_query!(
    physical_disk,
    rendezvous_local_storage_unencrypted_dataset
);

table! {
    fm_config (version) {
        version -> Int8,
        comment -> Text,
        time_modified -> Timestamptz,
        analysis_enabled -> Nullable<Bool>,
        sitrep_limit -> Nullable<Int8>,
        history_pruning_threshold -> Nullable<Int8>,
        certificate_expiry_warning_days -> Nullable<Int8>,
    }
}

table! {
    fm_sitrep (id) {
        id -> Uuid,
        parent_sitrep_id -> Nullable<Uuid>,
        inv_collection_id -> Uuid,
        time_created -> Timestamptz,
        creator_id -> Uuid,
        comment -> Text,
        next_inv_min_time_started -> Timestamptz,
        alert_generation -> Int8,
        support_bundle_generation -> Int8,
        problem_generation -> Int8,
    }
}

allow_tables_to_appear_in_same_query!(fm_sitrep, inv_collection);

table! {
    fm_sitrep_history (version) {
        version -> Int8,
        sitrep_id -> Uuid,
        time_made_current -> Timestamptz,
    }
}

allow_tables_to_appear_in_same_query!(fm_sitrep, fm_sitrep_history);

table! {
    fm_sitrep_analysis_report (sitrep_id) {
        sitrep_id -> Uuid,
        git_commit -> Text,
        input_report -> Jsonb,
        analysis_report -> Jsonb,
    }
}

allow_tables_to_appear_in_same_query!(fm_sitrep_analysis_report, fm_sitrep);

table! {
    disk_type_local_storage (disk_id) {
        disk_id -> Uuid,

        required_dataset_overhead -> Int8,

        local_storage_dataset_allocation_id -> Nullable<Uuid>,

        local_storage_unencrypted_dataset_allocation_id -> Nullable<Uuid>,
    }
}

table! {
    local_storage_dataset_allocation (id) {
        id -> Uuid,

        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        local_storage_dataset_id -> Uuid,
        pool_id -> Uuid,
        sled_id -> Uuid,

        dataset_size -> Int8,
    }
}

table! {
    local_storage_unencrypted_dataset_allocation (id) {
        id -> Uuid,

        time_created -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,

        local_storage_unencrypted_dataset_id -> Uuid,
        pool_id -> Uuid,
        sled_id -> Uuid,

        dataset_size -> Int8,
    }
}

allow_tables_to_appear_in_same_query!(
    disk_type_local_storage,
    local_storage_dataset_allocation
);

allow_tables_to_appear_in_same_query!(
    disk_type_local_storage,
    local_storage_unencrypted_dataset_allocation
);

allow_tables_to_appear_in_same_query!(
    rendezvous_local_storage_dataset,
    local_storage_dataset_allocation
);

allow_tables_to_appear_in_same_query!(
    rendezvous_local_storage_unencrypted_dataset,
    local_storage_unencrypted_dataset_allocation
);

table! {
    fm_case (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        de -> crate::enums::DiagnosisEngineEnum,

        created_sitrep_id -> Uuid,
        closed_sitrep_id -> Nullable<Uuid>,

        comment -> Text,
    }
}

table! {
    fm_fact_physical_disk (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        case_id -> Uuid,
        created_sitrep_id -> Uuid,
        comment -> Text,
        physical_disk_id -> Uuid,
        kind -> crate::enums::FmFactPhysicalDiskKindEnum,
        zpool_id -> Nullable<Uuid>,
        last_seen_health -> Nullable<crate::enums::InvZpoolHealthEnum>,
        observed_in_inv -> Nullable<Uuid>,
        time_observed -> Nullable<Timestamptz>,
    }
}

table! {
    fm_fact_saga (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        case_id -> Uuid,
        created_sitrep_id -> Uuid,
        comment -> Text,
        saga_id -> Uuid,
        kind -> crate::enums::FmFactSagaKindEnum,
        saga_state -> Nullable<crate::enums::SagaStateEnum>,
        last_event_time -> Nullable<Timestamptz>,
        current_sec -> Nullable<Uuid>,
        orphan_reason -> Nullable<crate::enums::FmFactSagaOrphanReasonEnum>,
    }
}

table! {
    fm_fact_certificate (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        case_id -> Uuid,
        created_sitrep_id -> Uuid,
        comment -> Text,
        silo_id -> Uuid,
        kind -> crate::enums::FmFactCertificateKindEnum,
        certificate_id -> Uuid,
        not_after -> Timestamptz,
    }
}

table! {
    fm_fact_smf_service (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        case_id -> Uuid,
        created_sitrep_id -> Uuid,
        comment -> Text,
        sled_id -> Uuid,
        zone_name -> Text,
        fmri -> Text,
        kind -> crate::enums::FmFactSmfServiceKindEnum,
        observed_in_inv -> Uuid,
        time_observed -> Timestamptz,
    }
}

table! {
    fm_ereport_in_case (sitrep_id, id) {
        id -> Uuid,
        restart_id -> Uuid,
        ena -> Int8,
        case_id -> Uuid,
        sitrep_id -> Uuid,
        assigned_sitrep_id -> Uuid,

        comment -> Text,
    }
}

allow_tables_to_appear_in_same_query!(fm_ereport_in_case, ereport);
allow_tables_to_appear_in_same_query!(fm_sitrep, fm_case);
allow_tables_to_appear_in_same_query!(fm_sitrep, fm_fact_physical_disk);
allow_tables_to_appear_in_same_query!(fm_case, fm_fact_physical_disk);
allow_tables_to_appear_in_same_query!(fm_sitrep, fm_fact_saga);
allow_tables_to_appear_in_same_query!(fm_case, fm_fact_saga);
allow_tables_to_appear_in_same_query!(fm_sitrep, fm_fact_certificate);
allow_tables_to_appear_in_same_query!(fm_case, fm_fact_certificate);
allow_tables_to_appear_in_same_query!(fm_sitrep, fm_fact_smf_service);
allow_tables_to_appear_in_same_query!(fm_case, fm_fact_smf_service);

table! {
    fm_alert_request (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        requested_sitrep_id -> Uuid,
        case_id -> Uuid,
        alert_class -> crate::enums::AlertClassEnum,
        payload -> Jsonb,
        comment -> Text,
        alert_version -> Int8,
    }
}

// FM support bundle requests, stored per-sitrep like alert requests.
table! {
    fm_support_bundle_request (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        requested_sitrep_id -> Uuid,
        case_id -> Uuid,
        comment -> Text,
    }
}

table! {
    fm_problem_request (sitrep_id, id) {
        id -> Uuid,
        sitrep_id -> Uuid,
        requested_sitrep_id -> Uuid,
        comment -> Text,
    }
}

table! {
    fm_problem_revision_request (sitrep_id, problem_id, revision) {
        problem_id -> Uuid,
        revision -> Int8,
        sitrep_id -> Uuid,
        requested_sitrep_id -> Uuid,
        time_resolved -> Nullable<Timestamptz>,
        code -> Int8,
        summary -> Text,
        description -> Text,
        action_required -> Text,
        resolution -> Nullable<Text>,
    }
}

table! {
    fm_case_problem (sitrep_id, case_id, problem_id) {
        case_id -> Uuid,
        problem_id -> Uuid,
        sitrep_id -> Uuid,
        linked_sitrep_id -> Uuid,
        comment -> Text,
    }
}

table! {
    fm_problem_alert (sitrep_id, problem_id, alert_id) {
        problem_id -> Uuid,
        alert_id -> Uuid,
        sitrep_id -> Uuid,
        linked_sitrep_id -> Uuid,
        revision -> Int8,
        comment -> Text,
    }
}

table! {
    fm_problem_support_bundle (sitrep_id, problem_id, support_bundle_id) {
        problem_id -> Uuid,
        support_bundle_id -> Uuid,
        sitrep_id -> Uuid,
        linked_sitrep_id -> Uuid,
        revision -> Int8,
        comment -> Text,
    }
}

// Child data selection tables owned by `fm_support_bundle_request`. Each table
// corresponds to a `BundleData` variant. Row existence means "include this
// category in the referenced bundle."

table! {
    fm_support_bundle_request_data_selection_flags (sitrep_id, request_id) {
        sitrep_id -> Uuid,
        request_id -> Uuid,
        include_reconfigurator -> Bool,
        include_sled_cubby_info -> Bool,
        include_sp_dumps -> Bool,
        include_sp_components -> Bool,
    }
}

table! {
    fm_support_bundle_request_data_selection_host_info (sitrep_id, request_id) {
        sitrep_id -> Uuid,
        request_id -> Uuid,
        all_sleds -> Bool,
        sled_ids -> Array<Uuid>,
    }
}

table! {
    fm_support_bundle_request_data_selection_ereports (sitrep_id, request_id) {
        sitrep_id -> Uuid,
        request_id -> Uuid,
        only_serials -> Array<Text>,
        only_classes -> Array<Text>,
    }
}

table! {
    fm_support_bundle_request_data_selection_time_range (sitrep_id, request_id) {
        sitrep_id -> Uuid,
        request_id -> Uuid,
        start_time -> Nullable<Timestamptz>,
        end_time -> Nullable<Timestamptz>,
    }
}

allow_tables_to_appear_in_same_query!(
    fm_support_bundle_request_data_selection_flags,
    fm_support_bundle_request_data_selection_host_info,
    fm_support_bundle_request_data_selection_ereports,
    fm_support_bundle_request_data_selection_time_range,
);

table! {
    rendezvous_alert_created (alert_id) {
        alert_id -> Uuid,
        created_at_generation -> Int8,
    }
}

joinable!(rendezvous_alert_created -> alert (alert_id));
allow_tables_to_appear_in_same_query!(alert, rendezvous_alert_created);

table! {
    rendezvous_support_bundle_created (support_bundle_id) {
        support_bundle_id -> Uuid,
        created_at_generation -> Int8,
    }
}

table! {
    rendezvous_problem_created (problem_id) {
        problem_id -> Uuid,
        created_at_generation -> Int8,
    }
}

table! {
    problem (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        time_deleted -> Nullable<Timestamptz>,
        current_revision -> Int8,
    }
}

table! {
    problem_revision (problem_id, revision) {
        problem_id -> Uuid,
        revision -> Int8,
        time_created -> Timestamptz,
        time_resolved -> Nullable<Timestamptz>,
        code -> Int8,
        summary -> Text,
        description -> Text,
        action_required -> Text,
        resolution -> Nullable<Text>,
    }
}

allow_tables_to_appear_in_same_query!(problem, problem_revision);
joinable!(problem_revision -> problem (problem_id));

table! {
    problem_alert (problem_id, alert_id) {
        problem_id -> Uuid,
        alert_id -> Uuid,
        revision -> Int8,
    }
}

allow_tables_to_appear_in_same_query!(alert, problem_alert);
allow_tables_to_appear_in_same_query!(rendezvous_alert_created, problem_alert);
allow_tables_to_appear_in_same_query!(problem, problem_alert);
allow_tables_to_appear_in_same_query!(alert, problem);
allow_tables_to_appear_in_same_query!(rendezvous_alert_created, problem);

table! {
    problem_support_bundle (problem_id, support_bundle_id) {
        problem_id -> Uuid,
        support_bundle_id -> Uuid,
        revision -> Int8,
    }
}

allow_tables_to_appear_in_same_query!(support_bundle, problem_support_bundle);
allow_tables_to_appear_in_same_query!(problem, problem_support_bundle);
allow_tables_to_appear_in_same_query!(support_bundle, problem);

table! {
    problem_causality (cause_id, consequence_id) {
        cause_id -> Uuid,
        cause_revision -> Int8,
        consequence_id -> Uuid,
        consequence_revision -> Int8,
        reason -> Text,
    }
}

allow_tables_to_appear_in_same_query!(problem, problem_causality);
allow_tables_to_appear_in_same_query!(problem_causality, problem_revision);

table! {
    fm_problem_causality (sitrep_id, cause_id, consequence_id) {
        sitrep_id -> Uuid,
        linked_sitrep_id -> Uuid,
        cause_id -> Uuid,
        cause_revision -> Int8,
        consequence_id -> Uuid,
        consequence_revision -> Int8,
        reason -> Text,
    }
}

table! {
    trust_quorum_configuration (rack_id, epoch) {
        rack_id -> Uuid,
        epoch -> Int8,
        last_committed_epoch -> Nullable<Int8>,
        state -> crate::enums::TrustQuorumConfigurationStateEnum,
        threshold -> Int2,
        commit_crash_tolerance -> Int2,
        coordinator -> Uuid,
        encrypted_rack_secrets_salt -> Nullable<Text>,
        encrypted_rack_secrets -> Nullable<Binary>,
        time_created -> Timestamptz,
        time_committing -> Nullable<Timestamptz>,
        time_committed -> Nullable<Timestamptz>,
        time_aborted -> Nullable<Timestamptz>,
        abort_reason -> Nullable<Text>,
        abort_kind -> Nullable<crate::enums::TrustQuorumAbortKindEnum>,
    }
}

table! {
    trust_quorum_member (rack_id, epoch, hw_baseboard_id) {
        rack_id -> Uuid,
        epoch -> Int8,
        hw_baseboard_id -> Uuid,
        state -> crate::enums::TrustQuorumMemberStateEnum,
        share_digest -> Nullable<Text>,
        time_prepared -> Nullable<Timestamptz>,
        time_committed -> Nullable<Timestamptz>,
    }
}

allow_tables_to_appear_in_same_query!(trust_quorum_member, hw_baseboard_id);
joinable!(trust_quorum_member -> hw_baseboard_id(hw_baseboard_id));

table! {
    wicket_ssh_auth (generation) {
        generation -> Int8,
        time_created -> Timestamptz,
        description -> Text,
        allow_support_keys -> Nullable<Bool>,
    }
}

table! {
    wicket_ssh_auth_key (generation, authorized_key) {
        generation -> Int8,
        authorized_key -> Text,
        description -> Text,
    }
}

// Declared as separate pairs rather than one three-table invocation, which
// would re-emit the `trust_quorum_member`/`hw_baseboard_id` impls above.
allow_tables_to_appear_in_same_query!(sled, hw_baseboard_id);
allow_tables_to_appear_in_same_query!(sled, trust_quorum_member);

// Used to count the regions on each expunged physical disk, grouped by
// whether they're read-only.
allow_columns_to_appear_in_same_group_by_clause!(
    physical_disk::id,
    physical_disk::serial,
    region::read_only,
);

table! {
    sled_expunge_request (id) {
        id -> Uuid,
        time_created -> Timestamptz,
        time_modified -> Timestamptz,
        generation -> Int8,
        rack_id -> Uuid,
        sled_id -> Uuid,
        hw_baseboard_id -> Uuid,
        sp_slot -> Nullable<Int4>,
        sp_slot_source -> Nullable<crate::enums::SledExpungeSpSlotSourceEnum>,
        tq_epoch -> Int8,
        state -> crate::enums::SledExpungeRequestStateEnum,
        time_state_updated -> Timestamptz,
        power_off_outcome -> Nullable<crate::enums::SledExpungePowerOffOutcomeEnum>,
        last_error -> Nullable<Text>,
        stop_reason -> Nullable<Text>,
    }
}
