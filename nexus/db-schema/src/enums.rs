// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Enumerations used in the database schema.

use diesel::SqlType;
use diesel::query_builder::QueryId;

/// Macro to define enums with static query IDs.
macro_rules! define_enums {
    ($($enum_name:ident => $postgres_name:literal),* $(,)?) => {
        $(
            #[derive(Clone, Copy, Debug, PartialEq, SqlType, QueryId)]
            #[diesel(postgres_type(name = $postgres_name, schema = "public"))]
            pub struct $enum_name;
        )*

        /// Returns a mapping from CRDB enum type name to the Diesel
        /// `type_name` string for every enum defined in this module.
        pub fn crdb_to_diesel_enum_type_names()
            -> Vec<(&'static str, &'static str)>
        {
            vec![
                $(($postgres_name, std::any::type_name::<$enum_name>()),)*
            ]
        }
    };
}

define_enums! {
    // Please keep this list in alphabetical order.
    AddressLotKindEnum => "address_lot_kind",
    AffinityPolicyEnum => "affinity_policy",
    AlertClassEnum => "alert_class",
    AuditLogActorKindEnum => "audit_log_actor_kind",
    AuditLogAuthMethodEnum => "audit_log_auth_method",
    AuditLogResultKindEnum => "audit_log_result_kind",
    AlertDeliveryTriggerEnum => "alert_delivery_trigger",
    AlertDeliveryStateEnum => "alert_delivery_state",
    AuthenticationModeEnum => "authentication_mode",
    BfdModeEnum => "bfd_mode",
    BlockSizeEnum => "block_size",
    BpDatasetDispositionEnum => "bp_dataset_disposition",
    BpPhysicalDiskDispositionEnum => "bp_physical_disk_disposition",
    BpSourceEnum => "bp_source",
    BpSledMeasurementsEnum => "bp_sled_measurements",
    BpZoneDispositionEnum => "bp_zone_disposition",
    BpZoneImageSourceEnum => "bp_zone_image_source",
    CabooseWhichEnum => "caboose_which",
    ClickhouseModeEnum => "clickhouse_mode",
    DatasetKindEnum => "dataset_kind",
    DbMetadataNexusStateEnum => "db_metadata_nexus_state",
    DiagnosisEngineEnum => "diagnosis_engine",
    DiskTypeEnum => "disk_type",
    DnsGroupEnum => "dns_group",
    DownstairsClientStopRequestReasonEnum => "downstairs_client_stop_request_reason_type",
    DownstairsClientStoppedReasonEnum => "downstairs_client_stopped_reason_type",
    EreporterTypeEnum => "ereporter_type",
    ExternalServiceKindEnum => "external_service_kind",
    FailureDomainEnum => "failure_domain",
    FmFactCertificateKindEnum => "fm_fact_certificate_kind",
    FmFactPhysicalDiskKindEnum => "fm_fact_physical_disk_kind",
    FmFactSagaKindEnum => "fm_fact_saga_kind",
    FmFactSagaOrphanReasonEnum => "fm_fact_saga_orphan_reason",
    FmFactSmfServiceKindEnum => "fm_fact_smf_service_kind",
    FmdInventoryErrorKindEnum => "fmd_inventory_error_kind",
    HwM2SlotEnum => "hw_m2_slot",
    HwPowerStateEnum => "hw_power_state",
    HwRotSlotEnum => "hw_rot_slot",
    IdentityProviderTypeEnum => "provider_type",
    IdentityTypeEnum => "identity_type",
    InstanceAutoRestartPolicyEnum => "instance_auto_restart",
    InstanceCpuPlatformEnum => "instance_cpu_platform",
    InstanceShutdownActionEnum => "instance_shutdown_action",
    InstanceStateEnum => "instance_state_v2",
    InstanceIntendedStateEnum => "instance_intended_state",
    InstanceVirtualPlatformEnum => "instance_virtual_platform",
    InvConfigReconcilerStatusKindEnum => "inv_config_reconciler_status_kind",
    InvPsuSlotEnum => "inv_psu_slot",
    InvSledUpdateDispositionEnum => "inv_sled_update_disposition",
    InvSvcEnabledNotOnlineStateEnum => "inv_svc_enabled_not_online_state",
    InvZoneImageSourceEnum => "inv_zone_image_source",
    InvZoneManifestSourceEnum => "inv_zone_manifest_source",
    InvZpoolHealthEnum => "inv_zpool_health",
    IpAttachStateEnum => "ip_attach_state",
    IpKindEnum => "ip_kind",
    IpPoolAssignmentEnum => "ip_pool_assignment",
    IpPoolResourceTypeEnum => "ip_pool_resource_type",
    IpPoolTypeEnum => "ip_pool_type",
    IpVersionEnum => "ip_version",
    MigrationStateEnum => "migration_state",
    MulticastGroupStateEnum => "multicast_group_state",
    MulticastGroupMemberParentKindEnum => "multicast_group_member_parent_kind",
    MulticastGroupMemberStateEnum => "multicast_group_member_state",
    NetworkInterfaceKindEnum => "network_interface_kind",
    OximeterReadModeEnum => "oximeter_read_mode",
    PhysicalDiskKindEnum => "physical_disk_kind",
    PhysicalDiskPolicyEnum => "physical_disk_policy",
    PhysicalDiskStateEnum => "physical_disk_state",
    SledUpdateRebootPolicyEnum => "sled_update_reboot_policy",
    ProducerKindEnum => "producer_kind",
    ReadOnlyTargetReplacementTypeEnum => "read_only_target_replacement_type",
    ReconfiguratorDisruptionPolicyEnum => "reconfigurator_disruption_policy",
    RegionReplacementStateEnum => "region_replacement_state",
    RegionReplacementStepTypeEnum => "region_replacement_step_type",
    RegionReservationPercentEnum => "region_reservation_percent",
    RegionSnapshotReplacementStateEnum => "region_snapshot_replacement_state",
    RegionSnapshotReplacementStepStateEnum => "region_snapshot_replacement_step_state",
    // NOTE: The database enum name starts with "clear_" for legacy reasons.
    // Prefer "remove" in the future.
    RemoveMupdateOverrideBootSuccessEnum => "clear_mupdate_override_boot_success",
    RotImageErrorEnum => "rot_image_error",
    RotPageWhichEnum => "root_of_trust_page_which",
    RouterRouteKindEnum => "router_route_kind",
    SagaAbandonReasonEnum => "saga_abandon_reason",
    SagaStateEnum => "saga_state",
    ServiceKindEnum => "service_kind",
    SledBpAvailabilityEnum => "sled_bp_availability",
    SledCpuFamilyEnum => "sled_cpu_family",
    SledExpungePowerOffOutcomeEnum => "sled_expunge_power_off_outcome",
    SledExpungeRequestStateEnum => "sled_expunge_request_state",
    SledExpungeSpSlotSourceEnum => "sled_expunge_sp_slot_source",
    SledPolicyEnum => "sled_policy",
    SledResourceVmmStateEnum => "sled_resource_vmm_state",
    SledRoleEnum => "sled_role",
    SledStateEnum => "sled_state",
    SledUpdateAvailabilityEnum => "sled_update_availability",
    SnapshotStateEnum => "snapshot_state",
    SpComponentPresenceEnum => "sp_component_presence",
    SpTypeEnum => "sp_type",
    SupportBundleStateEnum => "support_bundle_state",
    SwitchInterfaceKindEnum => "switch_interface_kind",
    SwitchLinkFecEnum => "switch_link_fec",
    SwitchLinkSpeedEnum => "switch_link_speed",
    SwitchPortGeometryEnum => "switch_port_geometry",
    SwitchSlotEnum => "switch_slot",
    TargetReleaseSourceEnum => "target_release_source",
    TrustQuorumAbortKindEnum => "trust_quorum_abort_kind",
    TrustQuorumConfigurationStateEnum => "trust_quorum_configuration_state",
    TrustQuorumMemberStateEnum => "trust_quorum_member_state",
    UpstairsRepairNotificationTypeEnum => "upstairs_repair_notification_type",
    UpstairsRepairTypeEnum => "upstairs_repair_type",
    UserDataExportResourceTypeEnum => "user_data_export_resource_type",
    UserDataExportStateEnum => "user_data_export_state",
    UserProvisionTypeEnum => "user_provision_type",
    VmmCpuPlatformEnum => "vmm_cpu_platform",
    VmmFailureReasonEnum => "vmm_failure_reason",
    VmmStateEnum => "vmm_state",
    VmmVirtualPlatformEnum => "vmm_virtual_platform",
    VolumeResourceUsageTypeEnum => "volume_resource_usage_type",
    VpcFirewallRuleActionEnum => "vpc_firewall_rule_action",
    VpcFirewallRuleDirectionEnum => "vpc_firewall_rule_direction",
    VpcFirewallRuleStatusEnum => "vpc_firewall_rule_status",
    VpcRouterKindEnum => "vpc_router_kind",
    WebhookDeliveryAttemptResultEnum => "webhook_delivery_attempt_result",
    ZoneTypeEnum => "zone_type",
}
