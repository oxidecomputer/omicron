// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Database test helpers. These are wrappers to make testing more compact.

use crate::authz;
use crate::context::OpContext;
use crate::db::DataStore;
use crate::db::datastore::ServiceIpPool;
use crate::db::pub_test_utils::TestDatabase;
use nexus_db_lookup::LookupPath;

use anyhow::Result;
use async_bb8_diesel::AsyncRunQueryDsl;
use chrono::Utc;
use diesel::prelude::*;
use diesel::result::DatabaseErrorKind;
use nexus_db_model::AffinityGroup;
use nexus_db_model::AntiAffinityGroup;
use nexus_db_model::BlockSize;
use nexus_db_model::ByteCount;
use nexus_db_model::Generation;
use nexus_db_model::HwBaseboardId;
use nexus_db_model::Image;
use nexus_db_model::Instance;
use nexus_db_model::InstanceRuntimeState;
use nexus_db_model::InstanceState;
use nexus_db_model::IpPool;
use nexus_db_model::IpPoolAssignment;
use nexus_db_model::Project;
use nexus_db_model::ProjectImage;
use nexus_db_model::ProjectImageIdentity;
use nexus_db_model::Resources;
use nexus_db_model::Sled;
use nexus_db_model::SledBaseboard;
use nexus_db_model::SledCpuFamily;
use nexus_db_model::SledSystemHardware;
use nexus_db_model::SledUpdate;
use nexus_db_model::Snapshot;
use nexus_db_model::SnapshotIdentity;
use nexus_db_model::SnapshotState;
use nexus_db_model::Vmm;
use nexus_db_schema::schema::hw_baseboard_id;
use nexus_types::external_api::affinity;
use nexus_types::external_api::instance as instance_types;
use nexus_types::external_api::project;
use nexus_types::identity::Asset;
use nexus_types::identity::Resource;
use nexus_types::tuf_repo::TufRepoDescription;
use omicron_common::api::external;
use omicron_generation_kinds::InstanceStateGeneration;
use omicron_generation_kinds::SledRegistrationGeneration;
use omicron_uuid_kinds::DbBaseboardUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::InstanceUuid;
use omicron_uuid_kinds::PropolisUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::TufRepoUuid;
use omicron_uuid_kinds::VolumeUuid;
use sled_hardware_types::BaseboardId;
use std::collections::BTreeMap;
use std::net::Ipv6Addr;
use std::net::SocketAddrV6;
use std::str::FromStr;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use tufaceous_artifact::Artifact;
use tufaceous_artifact::ArtifactHash;
use tufaceous_artifact::ArtifactSet;
use tufaceous_artifact::ArtifactVersion;
use uuid::Uuid;

/// Creates a project within the silo of "opctx".
pub async fn create_project(
    opctx: &OpContext,
    datastore: &DataStore,
    name: &'static str,
) -> (authz::Project, Project) {
    let authz_silo = opctx.authn.silo_required().unwrap();

    let project = Project::new(
        authz_silo.id(),
        project::ProjectCreate {
            identity: external::IdentityMetadataCreateParams {
                name: name.parse().unwrap(),
                description: "desc".to_string(),
            },
            defaults: None,
        },
    );
    datastore.project_create(&opctx, project).await.unwrap()
}

/// Creates a "fake" [`SledBaseboard`]
pub fn sled_baseboard_for_test() -> SledBaseboard {
    SledBaseboard {
        serial_number: Uuid::new_v4().to_string(),
        part_number: String::from("test-part"),
        revision: 1,
    }
}

/// A utility for creating a [`SledSystemHardware`]
pub struct SledSystemHardwareBuilder {
    is_scrimlet: bool,
    usable_hardware_threads: u32,
    usable_physical_ram: i64,
    reservoir_size: i64,
    cpu_family: SledCpuFamily,
}

impl Default for SledSystemHardwareBuilder {
    fn default() -> Self {
        Self {
            is_scrimlet: false,
            usable_hardware_threads: 4,
            usable_physical_ram: 1 << 40,
            reservoir_size: 1 << 39,
            cpu_family: SledCpuFamily::AmdMilan,
        }
    }
}

impl SledSystemHardwareBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_scrimlet(&mut self, is_scrimlet: bool) -> &mut Self {
        self.is_scrimlet = is_scrimlet;
        self
    }

    pub fn usable_hardware_threads(
        &mut self,
        usable_hardware_threads: u32,
    ) -> &mut Self {
        self.usable_hardware_threads = usable_hardware_threads;
        self
    }

    pub fn usable_physical_ram(
        &mut self,
        usable_physical_ram: i64,
    ) -> &mut Self {
        self.usable_physical_ram = usable_physical_ram;
        self
    }

    pub fn reservoir_size(&mut self, reservoir_size: i64) -> &mut Self {
        self.reservoir_size = reservoir_size;
        self
    }

    pub fn cpu_family(&mut self, family: SledCpuFamily) -> &mut Self {
        self.cpu_family = family;
        self
    }

    pub fn build(&self) -> SledSystemHardware {
        SledSystemHardware {
            is_scrimlet: self.is_scrimlet,
            usable_hardware_threads: self.usable_hardware_threads,
            usable_physical_ram: self.usable_physical_ram.try_into().unwrap(),
            reservoir_size: self.reservoir_size.try_into().unwrap(),
            cpu_family: self.cpu_family,
        }
    }
}

/// A utility for creating a [`SledUpdate`].
pub struct SledUpdateBuilder {
    sled_id: SledUuid,
    addr: SocketAddrV6,
    repo_depot_port: u16,
    rack_id: RackUuid,
    sled_hardware: SledSystemHardwareBuilder,
}

impl Default for SledUpdateBuilder {
    fn default() -> Self {
        Self {
            sled_id: SledUuid::new_v4(),
            addr: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0),
            repo_depot_port: 0,
            rack_id: RackUuid::new_v4(),
            sled_hardware: SledSystemHardwareBuilder::default(),
        }
    }
}

impl SledUpdateBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn sled_id(&mut self, sled_id: SledUuid) -> &mut Self {
        self.sled_id = sled_id;
        self
    }

    pub fn addr(&mut self, addr: SocketAddrV6) -> &mut Self {
        self.addr = addr;
        self
    }

    pub fn repo_depot_port(&mut self, repo_depot_port: u16) -> &mut Self {
        self.repo_depot_port = repo_depot_port;
        self
    }

    pub fn rack_id(&mut self, rack_id: RackUuid) -> &mut Self {
        self.rack_id = rack_id;
        self
    }

    pub fn hardware(&mut self) -> &mut SledSystemHardwareBuilder {
        &mut self.sled_hardware
    }

    pub fn build(&self) -> SledUpdate {
        SledUpdate::new(
            self.sled_id,
            self.addr,
            self.repo_depot_port,
            sled_baseboard_for_test(),
            self.sled_hardware.build(),
            self.rack_id,
            SledRegistrationGeneration::new(),
        )
    }
}

/// Upsert a sled and ensure that a row was written.
///
/// A row is written when:
///
/// * The sled is new.
/// * The sled is existing, not decommissioned, and at a newer
///   `SledRegistrationGeneration`.
pub async fn sled_upsert_expect_written(
    datastore: &DataStore,
    sled_update: SledUpdate,
) -> Sled {
    let sled_id = sled_update.id();
    datastore
        .sled_upsert(sled_update)
        .await
        .unwrap_or_else(|e| panic!("upserted sled {sled_id}: {e}"))
}

/// Insert a commissioned, in-service sled whose baseboard matches `baseboard_id`.
///
/// This lets tests create sleds in the `sled` table corresponding to a trust
/// quorum member.
///
/// `SledUpdateBuilder` always uses `sled_baseboard_for_test()`, so build the
/// `SledUpdate` directly to control the part number and serial.
pub async fn sled_upsert_for_baseboard(
    datastore: &DataStore,
    rack_id: RackUuid,
    baseboard_id: &BaseboardId,
) -> Sled {
    let sled_update = SledUpdate::new(
        SledUuid::new_v4(),
        SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0),
        0,
        SledBaseboard {
            serial_number: baseboard_id.serial_number.clone(),
            part_number: baseboard_id.part_number.clone(),
            revision: 1,
        },
        SledSystemHardwareBuilder::new().build(),
        rack_id,
        SledRegistrationGeneration::new(),
    );
    sled_upsert_expect_written(datastore, sled_update).await
}

/// Insert `count` unique baseboards and return them in `BaseboardId` order.
///
/// Serial numbers are of the form "serial-00000000", "serial-00000001", etc.
/// They are ascending for the lifetime of the process (with nextest's
/// process-per-test model, for the lifetime of the test).
pub async fn create_hw_baseboard_ids(
    db: &TestDatabase,
    count: usize,
) -> Vec<HwBaseboardId> {
    static NEXT_SERIAL: AtomicU32 = AtomicU32::new(0);

    let (_, datastore) = (db.opctx(), db.datastore());
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    use nexus_db_schema::schema::hw_baseboard_id::dsl;
    let hw_baseboard_ids: Vec<_> = (0..count)
        .map(|_| HwBaseboardId {
            id: DbBaseboardUuid::new_v4().into(),
            part_number: "test-part".to_string(),
            serial_number: format!(
                "serial-{:08}",
                NEXT_SERIAL.fetch_add(1, Ordering::Relaxed),
            ),
        })
        .collect();

    diesel::insert_into(dsl::hw_baseboard_id)
        .values(hw_baseboard_ids.clone())
        .execute_async(&*conn)
        .await
        .unwrap();

    hw_baseboard_ids
}

/// Insert the `hw_baseboard_id` row for `baseboard_id` if it is missing, and
/// returns the row.
pub async fn ensure_hw_baseboard_id(
    datastore: &DataStore,
    baseboard_id: BaseboardId,
) -> HwBaseboardId {
    let conn = datastore
        .pool_connection_for_tests()
        .await
        .expect("got a database connection");
    DataStore::hw_baseboard_ids_insert_conn(
        &conn,
        vec![HwBaseboardId::from(baseboard_id.clone())],
    )
    .await
    .expect("inserted the hw_baseboard_id row if it was missing");
    hw_baseboard_id::table
        .filter(hw_baseboard_id::part_number.eq(baseboard_id.part_number))
        .filter(hw_baseboard_id::serial_number.eq(baseboard_id.serial_number))
        .select(HwBaseboardId::as_select())
        .get_result_async(&*conn)
        .await
        .expect("read back the hw_baseboard_id row")
}

/// Insert a sled whose baseboard matches `hw`.
pub async fn insert_sled_for_baseboard(
    datastore: &DataStore,
    rack_id: RackUuid,
    hw: &HwBaseboardId,
) -> SledUuid {
    sled_upsert_for_baseboard(
        datastore,
        rack_id,
        &BaseboardId::from(hw.clone()),
    )
    .await
    .id()
}

/// Asserts that a sled upsert was rejected by one or more of the ON
/// CONFLICT filters.
pub async fn sled_upsert_expect_filtered(
    opctx: &OpContext,
    datastore: &DataStore,
    sled_update: SledUpdate,
) {
    let sled_id = sled_update.id();
    let sled_agent_gen = sled_update.sled_agent_gen;
    let (_, before) = LookupPath::new(opctx, datastore)
        .sled_id(sled_id)
        .fetch_for(authz::Action::Modify)
        .await
        .unwrap_or_else(|e| {
            panic!("fetched sled {sled_id} before the upsert: {e}")
        });

    match datastore.sled_upsert(sled_update).await {
        Ok(value) => panic!(
            "upsert of sled {sled_id} at registration generation \
             {sled_agent_gen} should have been filtered out and returned \
             an error, but it returned Ok: {value:?}"
        ),
        Err(error) => assert_eq!(
            error,
            external::Error::InternalError {
                internal_message: format!(
                    "Unknown diesel error creating Sled called \
                     \"{sled_id}\": Record not found"
                ),
            },
            "filtered upsert of sled {sled_id} at registration \
             generation {sled_agent_gen} should surface as diesel \
             NotFound through public_error_from_diesel with \
             ErrorHandler::Conflict"
        ),
    }

    let (_, after) = LookupPath::new(opctx, datastore)
        .sled_id(sled_id)
        .fetch_for(authz::Action::Modify)
        .await
        .unwrap_or_else(|e| {
            panic!("fetched sled {sled_id} after the upsert: {e}")
        });
    assert_eq!(
        after, before,
        "filtered upsert of sled {sled_id} should not change the sled row"
    );
}

pub fn small_resource_request() -> Resources {
    Resources::new(
        1,
        // Just require the bare non-zero amount of RAM.
        ByteCount::try_from(1024).unwrap(),
        ByteCount::try_from(1024).unwrap(),
    )
}

/// Helper function for creating an instance without a VMM.
pub async fn create_stopped_instance_record(
    opctx: &OpContext,
    datastore: &DataStore,
    authz_project: &authz::Project,
    name: &str,
) -> InstanceUuid {
    let instance = Instance::new(
        InstanceUuid::new_v4(),
        authz_project.id(),
        &instance_types::InstanceCreate {
            identity: external::IdentityMetadataCreateParams {
                name: name.parse().unwrap(),
                description: "".to_string(),
            },
            ncpus: 2i64.try_into().unwrap(),
            memory: external::ByteCount::from_gibibytes_u32(16),
            hostname: "myhostname".try_into().unwrap(),
            user_data: Vec::new(),
            network_interfaces:
                instance_types::InstanceNetworkInterfaceAttachment::DefaultDualStack,
            external_ips: Vec::new(),
            disks: Vec::new(),
            boot_disk: None,
            cpu_platform: None,
            virtual_platform: instance_types::InstanceVirtualPlatform::GenericV1Latest,
            ssh_public_keys: None,
            start: false,
            auto_restart_policy: Default::default(),
            anti_affinity_groups: Vec::new(),
            multicast_groups: Vec::new(),
            enable_jumbo_frames: false,
            stop_timeout_seconds: Default::default(),
        },
    );

    let instance = datastore
        .project_create_instance(&opctx, &authz_project, instance)
        .await
        .unwrap();

    let id = InstanceUuid::from_untyped_uuid(instance.id());
    datastore
        .instance_update_runtime(
            &id,
            &InstanceRuntimeState {
                nexus_state: InstanceState::NoVmm,
                time_updated: Utc::now(),
                propolis_id: None,
                migration_id: None,
                dst_propolis_id: None,
                generation: InstanceStateGeneration::new().next().into(),
                time_last_auto_restarted: None,
            },
        )
        .await
        .expect("Failed to update runtime state");

    id
}

pub async fn delete_instance_record(
    opctx: &OpContext,
    datastore: &DataStore,
    instance_id: InstanceUuid,
) {
    let (.., authz_instance) = LookupPath::new(opctx, datastore)
        .instance_id(instance_id.into_untyped_uuid())
        .lookup_for(authz::Action::Delete)
        .await
        .unwrap();
    datastore.project_delete_instance(&opctx, &authz_instance).await.unwrap();
}

pub async fn create_affinity_group(
    opctx: &OpContext,
    db: &DataStore,
    authz_project: &authz::Project,
    group_name: &'static str,
    policy: affinity::AffinityPolicy,
) -> AffinityGroup {
    db.affinity_group_create(
        &opctx,
        &authz_project,
        nexus_db_model::AffinityGroup::new(
            authz_project.id(),
            affinity::AffinityGroupCreate {
                identity: external::IdentityMetadataCreateParams {
                    name: group_name.parse().unwrap(),
                    description: "desc".to_string(),
                },
                policy,
                failure_domain: affinity::FailureDomain::Sled,
            },
        ),
    )
    .await
    .unwrap()
}

pub async fn delete_affinity_group(
    opctx: &OpContext,
    db: &DataStore,
    project_name: &'static str,
    group_name: &'static str,
) {
    let project = external::Name::from_str(project_name).unwrap();
    let group = external::Name::from_str(group_name).unwrap();
    let (.., authz_group) = LookupPath::new(opctx, db)
        .project_name_owned(project.into())
        .affinity_group_name_owned(group.into())
        .lookup_for(authz::Action::Delete)
        .await
        .unwrap();

    db.affinity_group_delete(&opctx, &authz_group).await.unwrap();
}

pub async fn create_anti_affinity_group(
    opctx: &OpContext,
    db: &DataStore,
    authz_project: &authz::Project,
    group_name: &'static str,
    policy: affinity::AffinityPolicy,
) -> AntiAffinityGroup {
    db.anti_affinity_group_create(
        &opctx,
        &authz_project,
        nexus_db_model::AntiAffinityGroup::new(
            authz_project.id(),
            affinity::AntiAffinityGroupCreate {
                identity: external::IdentityMetadataCreateParams {
                    name: group_name.parse().unwrap(),
                    description: "desc".to_string(),
                },
                policy,
                failure_domain: affinity::FailureDomain::Sled,
            },
        ),
    )
    .await
    .unwrap()
}

pub async fn delete_anti_affinity_group(
    opctx: &OpContext,
    db: &DataStore,
    project_name: &'static str,
    group_name: &'static str,
) {
    let project = external::Name::from_str(project_name).unwrap();
    let group = external::Name::from_str(group_name).unwrap();
    let (.., authz_group) = LookupPath::new(opctx, db)
        .project_name_owned(project.into())
        .anti_affinity_group_name_owned(group.into())
        .lookup_for(authz::Action::Delete)
        .await
        .unwrap();

    db.anti_affinity_group_delete(&opctx, &authz_group).await.unwrap();
}

pub async fn create_affinity_group_member(
    opctx: &OpContext,
    db: &DataStore,
    project_name: &'static str,
    group_name: &'static str,
    instance_id: InstanceUuid,
) -> Result<()> {
    let project = external::Name::from_str(project_name).unwrap();
    let group = external::Name::from_str(group_name).unwrap();
    let (.., authz_group) = LookupPath::new(opctx, db)
        .project_name_owned(project.into())
        .affinity_group_name_owned(group.into())
        .lookup_for(authz::Action::Modify)
        .await?;

    db.affinity_group_member_instance_add(opctx, &authz_group, instance_id)
        .await?;
    Ok(())
}

pub async fn create_anti_affinity_group_member(
    opctx: &OpContext,
    db: &DataStore,
    project_name: &'static str,
    group_name: &'static str,
    instance_id: InstanceUuid,
) -> Result<()> {
    let project = external::Name::from_str(project_name).unwrap();
    let group = external::Name::from_str(group_name).unwrap();
    let (.., authz_group) = LookupPath::new(opctx, db)
        .project_name_owned(project.into())
        .anti_affinity_group_name_owned(group.into())
        .lookup_for(authz::Action::Modify)
        .await?;

    db.anti_affinity_group_member_instance_add(
        opctx,
        &authz_group,
        instance_id,
    )
    .await?;
    Ok(())
}

pub async fn create_project_snapshot(
    opctx: &OpContext,
    datastore: &DataStore,
    authz_project: &authz::Project,
    disk_id: Uuid,
    name: &str,
) -> Snapshot {
    datastore
        .project_ensure_snapshot(
            &opctx,
            &authz_project,
            Snapshot {
                identity: SnapshotIdentity {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from(name.to_string())
                        .unwrap()
                        .into(),
                    description: "snapshot".into(),

                    time_created: Utc::now(),
                    time_modified: Utc::now(),
                    time_deleted: None,
                },

                project_id: authz_project.id().into(),
                disk_id,
                volume_id: VolumeUuid::new_v4().into(),
                destination_volume_id: VolumeUuid::new_v4().into(),

                generation: Generation::new(),
                state: SnapshotState::Creating,
                block_size: BlockSize::AdvancedFormat,

                size: external::ByteCount::from_gibibytes_u32(2).into(),
            },
        )
        .await
        .unwrap()
}

pub async fn create_project_image(
    opctx: &OpContext,
    datastore: &DataStore,
    authz_project: &authz::Project,
    name: &str,
) -> Image {
    let authz_silo = opctx.authn.silo_required().unwrap();

    datastore
        .project_image_create(
            &opctx,
            &authz_project,
            ProjectImage {
                identity: ProjectImageIdentity {
                    id: Uuid::new_v4(),
                    name: external::Name::try_from(name.to_string())
                        .unwrap()
                        .into(),
                    description: "description".into(),

                    time_created: Utc::now(),
                    time_modified: Utc::now(),
                    time_deleted: None,
                },

                silo_id: authz_silo.id().into(),
                project_id: authz_project.id().into(),
                volume_id: VolumeUuid::new_v4().into(),

                url: None,
                os: String::from("debian"),
                version: String::from("12"),
                digest: None,
                block_size: BlockSize::Iso,

                size: external::ByteCount::from_gibibytes_u32(1).into(),
            },
        )
        .await
        .unwrap()
}

/// Create a VMM record for testing.
pub async fn create_vmm_for_instance(
    opctx: &OpContext,
    datastore: &DataStore,
    instance_id: InstanceUuid,
    sled_id: SledUuid,
) -> PropolisUuid {
    let vmm_id = PropolisUuid::new_v4();
    let vmm = Vmm::new(
        vmm_id,
        instance_id,
        sled_id,
        "127.0.0.1".parse().unwrap(), // Test IP
        12400,                        // Test port
        nexus_db_model::VmmCpuPlatform::SledDefault, // Test CPU platform
        nexus_db_model::VmmVirtualPlatform::GenericV1P0, // Test virtual platform
    );
    datastore.vmm_insert(opctx, vmm).await.expect("Should create VMM");
    vmm_id
}

/// Update instance runtime to point to a VMM.
pub async fn attach_instance_to_vmm(
    opctx: &OpContext,
    datastore: &DataStore,
    authz_project: &authz::Project,
    instance_id: InstanceUuid,
    vmm_id: PropolisUuid,
) {
    // Fetch current instance to get generation
    let authz_instance = authz::Instance::new(
        authz_project.clone(),
        instance_id.into_untyped_uuid(),
        external::LookupType::ById(instance_id.into_untyped_uuid()),
    );
    let instance = datastore
        .instance_refetch(opctx, &authz_instance)
        .await
        .expect("Should fetch instance");

    datastore
        .instance_update_runtime(
            &instance_id,
            &InstanceRuntimeState {
                nexus_state: InstanceState::Vmm,
                propolis_id: Some(vmm_id.into_untyped_uuid()),
                dst_propolis_id: None,
                migration_id: None,
                generation: InstanceStateGeneration::from(
                    instance.runtime().generation,
                )
                .next()
                .into(),
                time_updated: Utc::now(),
                time_last_auto_restarted: None,
            },
        )
        .await
        .expect("Should update instance runtime state");
}

/// Create an instance with an associated VMM (convenience function).
pub async fn create_instance_with_vmm(
    opctx: &OpContext,
    datastore: &DataStore,
    authz_project: &authz::Project,
    instance_name: &str,
    sled_id: SledUuid,
) -> (InstanceUuid, PropolisUuid) {
    let instance_id = create_stopped_instance_record(
        opctx,
        datastore,
        authz_project,
        instance_name,
    )
    .await;

    let vmm_id =
        create_vmm_for_instance(opctx, datastore, instance_id, sled_id).await;

    attach_instance_to_vmm(
        opctx,
        datastore,
        authz_project,
        instance_id,
        vmm_id,
    )
    .await;

    (instance_id, vmm_id)
}

pub async fn insert_test_tuf_repo(
    opctx: &OpContext,
    datastore: &DataStore,
    version: u32,
) -> TufRepoUuid {
    let repo = make_test_repo(version);
    datastore
        .tuf_repo_insert(opctx, &repo)
        .await
        .expect("inserting repo")
        .recorded
        .repo
        .id()
}

fn make_test_repo(version: u32) -> TufRepoDescription {
    // We just need a unique hash for each repo.  We'll key it on the
    // version for determinism.
    let version_bytes = version.to_le_bytes();
    let hash_bytes: [u8; 32] = std::array::from_fn(|i| version_bytes[i % 4]);
    let hash = ArtifactHash(hash_bytes);
    let system_version = semver::Version::new(u64::from(version), 0, 0);
    let artifact_version = ArtifactVersion::new(system_version.to_string())
        .expect("valid artifact version");
    TufRepoDescription {
        artifacts: ArtifactSet::from([Artifact {
            version: artifact_version,
            tags: BTreeMap::from([(
                "kind".to_string(),
                "cool-blob".to_string(),
            )]),
            hash,
            length: 0,
        }]),
        metadata: BTreeMap::from([("repo".to_string(), "yes".to_string())]),
        system_version,
        hash,
        file_name: String::new(),
    }
}

/// Create a system-service IP pool of the given IP version, using the built-in
/// service pool name and description, and return it.
///
/// Tests that need a system-service IP pool to exist (for example, to allocate
/// service external IPs or NICs) should call this first.
///
/// This is idempotent: if the pool already exists, it is looked up and returned
/// rather than recreated.
pub async fn create_service_ip_pool(
    opctx: &OpContext,
    datastore: &DataStore,
    name: &str,
    version: external::IpVersion,
) -> ServiceIpPool {
    let description = format!("IP{version} IP Pool for Oxide Services");
    let name: external::Name = name.parse().expect("valid service pool name");
    let pool = IpPool::new(
        &external::IdentityMetadataCreateParams {
            name: name.clone(),
            description: description.to_string(),
        },
        version.into(),
        IpPoolAssignment::SystemServices,
    );
    let db_pool = match datastore.ip_pool_create(opctx, pool).await {
        Ok(db_pool) => db_pool,
        Err(external::Error::ObjectAlreadyExists { .. }) => {
            let (_authz_pool, db_pool) = LookupPath::new(opctx, datastore)
                .ip_pool_name(&nexus_db_model::Name(name))
                .fetch()
                .await
                .expect("existing service IP pool");
            db_pool
        }
        Err(e) => panic!("failed to create service IP pool: {e}"),
    };
    let id = db_pool.id();
    let authz_pool =
        authz::IpPool::new(authz::FLEET, id, external::LookupType::ById(id));
    ServiceIpPool { authz_pool, db_pool }
}

/// Assert that `result` failed with a constraint violation error of kind `kind`
/// (such as a `CHECK` or `UNIQUE` constraint violation), and return the name of
/// the constraint that was violated.
///
/// Panics if the database error doesn't have an associated constraint name.
pub fn expect_constraint_violation<'a, T: std::fmt::Debug>(
    result: &'a Result<T, diesel::result::Error>,
    kind: DatabaseErrorKind,
    context: &str,
) -> &'a str {
    let Err(diesel::result::Error::DatabaseError(actual_kind, info)) = result
    else {
        panic!(
            "{context}: the result is a {kind:?} database error: {result:#?}"
        );
    };
    assert_eq!(
        *actual_kind, kind,
        "{context}: the database error is {kind:?}: {info:?}",
    );
    info.constraint_name().unwrap_or_else(|| {
        panic!("{context}: the {kind:?} error names a constraint: {info:?}")
    })
}
