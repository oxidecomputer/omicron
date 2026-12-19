// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::net::IpAddr;

use async_bb8_diesel::AsyncRunQueryDsl;
use diesel::prelude::*;
use dropshot::HttpErrorResponseBody;
use http::{Method, StatusCode};
use nexus_db_lookup::LookupPath;
use nexus_db_model::{
    IpNet, IpVersion as DbIpVersion, Name, NetworkInterfaceKind,
    Probe as DbProbe,
};
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::datastore::ProbeMulticastMembership;
use nexus_db_schema::schema::{external_ip, nat_entry, network_interface};
use nexus_test_utils::{
    SLED_AGENT_UUID,
    http_testing::{AuthnMode, NexusRequest, RequestBuilder},
    resource_helpers::{create_default_ip_pools, create_project, object_get},
};
use nexus_test_utils_macros::nexus_test;
use nexus_types::external_api::ip_pool::{IpPoolUtilization, PoolSelector};
use nexus_types::external_api::probe::{ProbeCreate, ProbeInfo};
use omicron_common::api::external::{Error, Name as ExternalName};
use omicron_common::api::external::{
    IdentityMetadataCreateParams, IpVersion, Probe,
};
use omicron_uuid_kinds::MulticastGroupUuid;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

#[nexus_test]
async fn test_probe_basic_crud(ctx: &ControlPlaneTestContext) {
    let client = &ctx.external_client;

    let (_v4_pool, v6_pool) = create_default_ip_pools(&client).await;
    create_project(&client, "nebula").await;

    let probes = NexusRequest::iter_collection_authn::<ProbeInfo>(
        client,
        "/experimental/v1/probes?project=nebula",
        "",
        None,
    )
    .await
    .expect("Failed to list probes")
    .all_items;

    assert_eq!(probes.len(), 0, "Expected zero probes");

    let params = ProbeCreate {
        identity: IdentityMetadataCreateParams {
            name: "class1".parse().unwrap(),
            description: "subspace relay probe".to_owned(),
        },
        pool_selector: PoolSelector::Explicit {
            pool: v6_pool.identity.name.clone().into(),
        },
        sled: SLED_AGENT_UUID.parse().unwrap(),
        multicast_groups: Vec::new(),
    };

    let created: Probe = NexusRequest::objects_post(
        client,
        "/experimental/v1/probes?project=nebula",
        &params,
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();

    let probes = NexusRequest::iter_collection_authn::<ProbeInfo>(
        client,
        "/experimental/v1/probes?project=nebula",
        "",
        None,
    )
    .await
    .expect("Failed to list probes")
    .all_items;

    assert_eq!(probes.len(), 1, "Expected one probe");
    assert_eq!(probes[0].id, created.identity.id);

    let counts = probe_ip_and_nic_counts(ctx, v6_pool.identity.id).await;
    assert_eq!(
        counts,
        (1, 1),
        "after create: expected (1, 1), Received {counts:?}"
    );
    let ip_before = probe_ip(ctx, "class1").await;
    let nat = probe_nat_entry_count(ctx, ip_before).await;
    assert_eq!(nat, 1);

    let error: HttpErrorResponseBody = NexusRequest::new(
        RequestBuilder::new(
            client,
            Method::POST,
            "/experimental/v1/probes?project=nebula",
        )
        .body(Some(&params))
        .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();
    assert_eq!(error.message, "already exists: probe \"class1\"");

    let counts = probe_ip_and_nic_counts(ctx, v6_pool.identity.id).await;
    assert_eq!(
        counts,
        (1, 1),
        "after duplicate created: expected (1, 1), Received {counts:?}"
    );
    let allocated = pool_allocated(ctx, "default-v6").await;
    assert_eq!(
        allocated, 1.0,
        "after duplicate created: expected 1 allocated, Received {allocated}"
    );
    assert_eq!(probe_ip(ctx, "class1").await, ip_before);
    assert_eq!(probe_nat_entry_count(ctx, ip_before).await, 1);

    let datastore = ctx.server.server_context().nexus.datastore();
    let opctx = OpContext::for_tests(ctx.logctx.log.clone(), datastore.clone());
    let (.., authz_project) = LookupPath::new(&opctx, datastore)
        .project_name(&Name::from("nebula".parse::<ExternalName>().unwrap()))
        .lookup_for(authz::Action::CreateChild)
        .await
        .unwrap();
    let class2 = DbProbe::from_create(
        &ProbeCreate {
            identity: IdentityMetadataCreateParams {
                name: "class2".parse().unwrap(),
                description: String::new(),
            },
            ..params.clone()
        },
        authz_project.id(),
    );
    let error = datastore
        .probe_create(
            &opctx,
            &authz_project,
            &class2,
            None,
            Some(DbIpVersion::V6),
            &[ProbeMulticastMembership {
                group_id: MulticastGroupUuid::new_v4(),
                source_ips: Vec::new(),
            }],
        )
        .await
        .expect_err("attaching to a missing group should fail");
    assert!(
        matches!(error, Error::InvalidRequest { .. }),
        "Received {error:?}"
    );
    let counts = probe_ip_and_nic_counts(ctx, v6_pool.identity.id).await;
    assert_eq!(
        counts,
        (1, 1),
        "after failed attach: expected (1, 1), Received {counts:?}"
    );
    let nat = nat_entry_count(ctx).await;
    assert_eq!(
        nat, 1,
        "after failed attach: expected 1 NAT entry, Received {nat}"
    );

    let error: HttpErrorResponseBody = NexusRequest::expect_failure(
        client,
        StatusCode::NOT_FOUND,
        Method::GET,
        "/experimental/v1/probes/class2?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();
    assert_eq!(error.message, "not found: probe with name \"class2\"");

    NexusRequest::object_get(
        client,
        "/experimental/v1/probes/class1?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("failed to view probe")
    .parsed_body::<ProbeInfo>()
    .expect("failed to parse probe info");

    let fetched: ProbeInfo = NexusRequest::object_get(
        client,
        "/experimental/v1/probes/class1?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();

    assert_eq!(fetched.id, created.identity.id);

    NexusRequest::object_delete(
        client,
        "/experimental/v1/probes/class1?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap();

    let probes = NexusRequest::iter_collection_authn::<ProbeInfo>(
        client,
        "/experimental/v1/probes?project=nebula",
        "",
        None,
    )
    .await
    .expect("Failed to list probes after delete")
    .all_items;

    assert_eq!(probes.len(), 0, "Expected zero probes");

    let counts = probe_ip_and_nic_counts(ctx, v6_pool.identity.id).await;
    assert_eq!(
        counts,
        (0, 0),
        "after delete: expected (0, 0), Received {counts:?}"
    );
    let allocated = pool_allocated(ctx, "default-v6").await;
    assert_eq!(
        allocated, 0.0,
        "after delete: expected 0 allocated, Received {allocated}"
    );
    let nat = probe_nat_entry_count(ctx, ip_before).await;
    assert_eq!(nat, 0, "after delete: expected 0 NAT entries, Received {nat}");
}

async fn probe_nat_entry_count(
    ctx: &ControlPlaneTestContext,
    ip: IpAddr,
) -> i64 {
    let datastore = ctx.server.server_context().nexus.datastore();
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    nat_entry::table
        .filter(nat_entry::external_address.eq(IpNet::from(ip)))
        .filter(nat_entry::time_deleted.is_null())
        .count()
        .get_result_async::<i64>(&*conn)
        .await
        .unwrap()
}

async fn nat_entry_count(ctx: &ControlPlaneTestContext) -> i64 {
    let datastore = ctx.server.server_context().nexus.datastore();
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    nat_entry::table
        .filter(nat_entry::time_deleted.is_null())
        .count()
        .get_result_async::<i64>(&*conn)
        .await
        .unwrap()
}

async fn probe_ip_and_nic_counts(
    ctx: &ControlPlaneTestContext,
    pool_id: uuid::Uuid,
) -> (i64, i64) {
    let datastore = ctx.server.server_context().nexus.datastore();
    let conn = datastore.pool_connection_for_tests().await.unwrap();
    let ips = external_ip::table
        .filter(external_ip::ip_pool_id.eq(pool_id))
        .filter(external_ip::is_probe.eq(true))
        .filter(external_ip::time_deleted.is_null())
        .count()
        .get_result_async::<i64>(&*conn)
        .await
        .unwrap();
    let nics = network_interface::table
        .filter(network_interface::kind.eq(NetworkInterfaceKind::Probe))
        .filter(network_interface::time_deleted.is_null())
        .count()
        .get_result_async::<i64>(&*conn)
        .await
        .unwrap();
    (ips, nics)
}

async fn pool_allocated(ctx: &ControlPlaneTestContext, pool: &str) -> f64 {
    let utilization: IpPoolUtilization = object_get(
        &ctx.external_client,
        &format!("/v1/system/ip-pools/{pool}/utilization"),
    )
    .await;
    utilization.capacity - utilization.remaining
}

async fn probe_ip(ctx: &ControlPlaneTestContext, name: &str) -> IpAddr {
    let info: ProbeInfo = object_get(
        &ctx.external_client,
        &format!("/experimental/v1/probes/{name}?project=nebula"),
    )
    .await;
    info.external_ips[0].ip
}

/// Test that probes can use PoolSelector::Default with `ip_version` to
/// disambiguate between IPv4 and IPv6 default pools in a dual-stack setup.
#[nexus_test]
async fn test_probe_pool_selector_ip_version(ctx: &ControlPlaneTestContext) {
    let client = &ctx.external_client;

    // Create both IPv4 and IPv6 default pools (dual-stack setup)
    create_default_ip_pools(&client).await;
    create_project(&client, "nebula").await;

    // Create probe using default pool with IPv6 preference
    let params_v6 = ProbeCreate {
        identity: IdentityMetadataCreateParams {
            name: "probe-v6".parse().unwrap(),
            description: "IPv6 probe".to_owned(),
        },
        pool_selector: PoolSelector::Auto { ip_version: Some(IpVersion::V6) },
        sled: SLED_AGENT_UUID.parse().unwrap(),
        multicast_groups: Vec::new(),
    };

    let created_v6: Probe = NexusRequest::objects_post(
        client,
        "/experimental/v1/probes?project=nebula",
        &params_v6,
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();

    // Verify the probe was created
    let probe_info: ProbeInfo = NexusRequest::object_get(
        client,
        "/experimental/v1/probes/probe-v6?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();

    assert_eq!(probe_info.id, created_v6.identity.id);
    // Verify the probe got an IPv6 address
    assert!(
        !probe_info.external_ips.is_empty(),
        "Probe should have an external IP"
    );
    assert!(
        probe_info.external_ips[0].ip.is_ipv6(),
        "Probe should have an IPv6 address, got {:?}",
        probe_info.external_ips[0].ip
    );

    // Create probe using default pool with IPv4 preference
    let params_v4 = ProbeCreate {
        identity: IdentityMetadataCreateParams {
            name: "probe-v4".parse().unwrap(),
            description: "IPv4 probe".to_owned(),
        },
        pool_selector: PoolSelector::Auto { ip_version: Some(IpVersion::V4) },
        sled: SLED_AGENT_UUID.parse().unwrap(),
        multicast_groups: Vec::new(),
    };

    let created_v4: Probe = NexusRequest::objects_post(
        client,
        "/experimental/v1/probes?project=nebula",
        &params_v4,
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();

    // Verify the probe was created with IPv4
    let probe_info_v4: ProbeInfo = NexusRequest::object_get(
        client,
        "/experimental/v1/probes/probe-v4?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();

    assert_eq!(probe_info_v4.id, created_v4.identity.id);
    assert!(
        !probe_info_v4.external_ips.is_empty(),
        "Probe should have an external IP"
    );
    assert!(
        probe_info_v4.external_ips[0].ip.is_ipv4(),
        "Probe should have an IPv4 address, got {:?}",
        probe_info_v4.external_ips[0].ip
    );

    // Cleanup
    NexusRequest::object_delete(
        client,
        "/experimental/v1/probes/probe-v6?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap();

    NexusRequest::object_delete(
        client,
        "/experimental/v1/probes/probe-v4?project=nebula",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap();
}
