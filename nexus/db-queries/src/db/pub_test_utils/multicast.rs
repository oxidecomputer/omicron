// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Multicast-specific datastore test helpers.

use std::net::{IpAddr, Ipv4Addr};

use dpd_types::mcast::{ExactSource, ExternalMulticastIp};
use uuid::Uuid;

use nexus_db_model::{
    ExternalMulticastGroup, IncompleteIpPoolResource, IncompleteVpc, IpPool,
    IpPoolAssignment, IpPoolResourceType, IpVersion,
};
use nexus_types::external_api::vpc;
use nexus_types::identity::Resource;
use omicron_common::address::{IpRange, Ipv4Range};
use omicron_common::api::external::{IdentityMetadataCreateParams, LookupType};
use omicron_uuid_kinds::{GenericUuid, MulticastGroupUuid, SledUuid};

use crate::authz;
use crate::context::OpContext;
use crate::db::DataStore;
use crate::db::datastore::multicast::members::{
    MulticastJoinByIp, ResolvedMulticastJoin,
};
use crate::db::datastore::multicast::range::MulticastRange;
use crate::db::datastore::multicast::{
    MulticastGroupAllocationParams, MulticastIpAllocation,
};
use crate::db::pub_test_utils::helpers::{
    SledUpdateBuilder, create_project, sled_upsert_expect_written,
};
use omicron_uuid_kinds::ProjectUuid;

pub fn asm_join(
    group: &ExternalMulticastGroup,
    source_ips: Option<&[IpAddr]>,
) -> ResolvedMulticastJoin {
    let ip = group.dpd_multicast_ip().unwrap();
    assert!(!ip.is_ssm(), "{ip} is SSM");
    join(group, ip, source_ips)
}

pub fn ssm_join(
    group: &ExternalMulticastGroup,
    source_ips: &[IpAddr],
) -> ResolvedMulticastJoin {
    let ip = group.dpd_multicast_ip().unwrap();
    assert!(ip.is_ssm(), "{ip} is ASM");
    join(group, ip, Some(source_ips))
}

fn join(
    group: &ExternalMulticastGroup,
    ip: ExternalMulticastIp,
    source_ips: Option<&[IpAddr]>,
) -> ResolvedMulticastJoin {
    let sources = source_ips.map(|ips| {
        ips.iter().map(|ip| ExactSource::new(*ip).unwrap()).collect::<Vec<_>>()
    });
    MulticastJoinByIp::new(ip, sources.as_deref())
        .unwrap()
        .resolve(group)
        .unwrap()
}

/// Common test setup for multicast datastore tests.
pub struct TestSetup {
    pub authz_project: authz::Project,
    pub project_id: ProjectUuid,
    pub authz_pool: authz::IpPool,
    pub authz_vpc: authz::Vpc,
    pub vpc_id: Uuid,
    pub sled_id: SledUuid,
}

/// Create a standard test setup with database, project, IP pool, and sled.
pub async fn create_test_setup(
    opctx: &OpContext,
    datastore: &DataStore,
    pool_name: &'static str,
    project_name: &'static str,
) -> TestSetup {
    create_test_setup_with_range(
        opctx,
        datastore,
        pool_name,
        project_name,
        (224, 10, 1, 1),
        (224, 10, 1, 254),
    )
    .await
}

/// Create a test setup with a custom IPv4 multicast range for the pool.
pub async fn create_test_setup_with_range(
    opctx: &OpContext,
    datastore: &DataStore,
    pool_name: &'static str,
    project_name: &'static str,
    range_start: (u8, u8, u8, u8),
    range_end: (u8, u8, u8, u8),
) -> TestSetup {
    // Create project using the existing helper
    let (authz_project, project) =
        create_project(opctx, datastore, project_name).await;
    let project_id = project.id();

    // Create VPC for multicast groups
    let vpc_params = vpc::VpcCreate {
        identity: IdentityMetadataCreateParams {
            name: format!("{}-vpc", project_name).parse().unwrap(),
            description: format!("Test VPC for project {}", project_name),
        },
        ipv6_prefix: None,
        dns_name: format!("{}-vpc", project_name).parse().unwrap(),
        defaults: None,
    };

    let vpc = IncompleteVpc::new(
        Uuid::new_v4(),
        project_id,
        Uuid::new_v4(), // system_router_id
        vpc_params,
    )
    .expect("Should create incomplete VPC");

    let (authz_vpc, vpc_record) = datastore
        .project_create_vpc(&opctx, &authz_project, vpc)
        .await
        .expect("Should create VPC");
    let vpc_id = vpc_record.id();

    // Create multicast IP pool
    let pool_identity = IdentityMetadataCreateParams {
        name: pool_name.parse().unwrap(),
        description: format!("Test multicast pool: {}", pool_name),
    };

    let ip_pool = datastore
        .ip_pool_create(
            &opctx,
            IpPool::new_multicast(
                &pool_identity,
                IpVersion::V4,
                IpPoolAssignment::Silos,
            ),
        )
        .await
        .expect("Should create multicast IP pool");

    let authz_pool = authz::IpPool::new(
        crate::authz::FLEET,
        ip_pool.id(),
        LookupType::ById(ip_pool.id()),
    );

    // Add range to pool
    let range = IpRange::V4(
        Ipv4Range::new(
            Ipv4Addr::new(
                range_start.0,
                range_start.1,
                range_start.2,
                range_start.3,
            ),
            Ipv4Addr::new(range_end.0, range_end.1, range_end.2, range_end.3),
        )
        .unwrap(),
    );
    datastore
        .ip_pool_add_multicast_range(
            &opctx,
            &authz_pool,
            &ip_pool,
            &MulticastRange::new(&range).unwrap(),
        )
        .await
        .expect("Should add multicast range to pool");

    // Link pool to silo
    let link = IncompleteIpPoolResource {
        resource_id: opctx
            .authn
            .silo_required()
            .unwrap()
            .id()
            .into_untyped_uuid(),
        resource_type: IpPoolResourceType::Silo,
        ip_pool_id: ip_pool.id(),
        is_default: false,
    };
    datastore
        .ip_pool_link_silo(&opctx, link)
        .await
        .expect("Should link multicast pool to silo");

    // Create sled
    let sled_id = SledUuid::new_v4();
    let sled_update = SledUpdateBuilder::new().sled_id(sled_id).build();
    sled_upsert_expect_written(datastore, sled_update).await;

    TestSetup {
        authz_project,
        project_id,
        authz_pool,
        authz_vpc,
        vpc_id,
        sled_id,
    }
}

/// Create a test multicast group with the given parameters.
pub async fn create_test_group(
    opctx: &OpContext,
    datastore: &DataStore,
    group_name: &str,
    multicast_ip: &str,
) -> nexus_db_model::ExternalMulticastGroup {
    create_test_group_with_state(
        opctx,
        datastore,
        group_name,
        multicast_ip,
        false,
    )
    .await
}

/// Create a test multicast group, optionally transitioning to "Active" state.
pub async fn create_test_group_with_state(
    opctx: &OpContext,
    datastore: &DataStore,
    group_name: &str,
    multicast_ip: &str,
    make_active: bool,
) -> nexus_db_model::ExternalMulticastGroup {
    let params = MulticastGroupAllocationParams {
        identity: IdentityMetadataCreateParams {
            name: group_name.parse().unwrap(),
            description: format!("Test group: {group_name}"),
        },
        ip_allocation: MulticastIpAllocation::Explicit {
            ip: multicast_ip.parse().unwrap(),
        },
    };

    let group = datastore
        .multicast_group_create(&opctx, &params)
        .await
        .expect("Should create multicast group");

    if make_active {
        datastore
            .multicast_group_set_active(
                opctx,
                MulticastGroupUuid::from_untyped_uuid(group.id()),
            )
            .await
            .expect("Should transition group to 'Active' state");
    }

    group
}
