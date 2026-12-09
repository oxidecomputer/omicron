// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Integration tests for sled expunge requests.
//!
//! # Notes
//!
//! The simulated sled agent doesn't currently implement trust quorum, so TQ
//! changes don't progress on their own here. The tests in this file drive the
//! TQ state machine manually.
//!
//! Expunging a sled removes it from the trust quorum, so the sled has to be a
//! trust quorum member first. The test rack starts at epoch 1, and none of the
//! simulated sleds are members of that configuration. So each test sets up
//! epoch 2, which adds them.
//!
//! When epoch 2 is proposed, Nexus picks its coordinator from the members of
//! epoch 2 that:
//!
//! * committed epoch 1; and
//! * have an in-service sled row.
//!
//! In the test rack, none of the sleds meets both conditions. The members of
//! epoch 1 don't have any sled rows, and the simulated sleds have sled rows but
//! weren't in epoch 1. So each test:
//!
//! 1. Takes one member of epoch 1 (the _fake member_), and creates a sled row
//!    for it with `commission_fake_trust_quorum_member`.
//! 2. Proposes epoch 2 with the simulated sleds and the fake member. The fake
//!    member is then the only possible coordinator.
//! 3. Commits epoch 2 through the datastore.

use super::endpoints::HARDWARE_SLED_EXPUNGE_REQUESTS_URL;
use async_bb8_diesel::AsyncRunQueryDsl;
use dropshot::HttpErrorResponseBody;
use dropshot::test_util::ClientTestContext;
use gateway_test_utils::setup::sim_gimlet_serial;
use http::Method;
use http::StatusCode;
use nexus_db_lookup::LookupPath;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::model::CrucibleDataset;
use nexus_db_queries::db::model::PhysicalDisk;
use nexus_db_queries::db::model::PhysicalDiskKind;
use nexus_db_queries::db::model::Region;
use nexus_db_queries::db::model::RegionSnapshot;
use nexus_db_queries::db::model::Zpool;
use nexus_db_queries::db::pub_test_utils::trust_quorum::TrustQuorumConfigDriver;
use nexus_lockstep_client::types::LastResult;
use nexus_test_utils::ControlPlaneBuilder;
use nexus_test_utils::background::activate_background_task_with_timeout;
use nexus_test_utils::background::run_inventory_collection;
use nexus_test_utils::background::run_inventory_loader;
use nexus_test_utils::http_testing::AuthnMode;
use nexus_test_utils::http_testing::NexusRequest;
use nexus_test_utils::http_testing::RequestBuilder;
use nexus_test_utils::resource_helpers::object_get;
use nexus_test_utils::trust_quorum::commission_fake_trust_quorum_member;
use nexus_types::external_api::rack::RackMembershipVersion;
use nexus_types::external_api::sled::DEFAULT_MAX_CRUCIBLE_RESOURCES;
use nexus_types::external_api::sled::SledExpungeAbortReason;
use nexus_types::external_api::sled::SledExpungeCubby;
use nexus_types::external_api::sled::SledExpungeCubbySource;
use nexus_types::external_api::sled::SledExpungeLimitOverrides;
use nexus_types::external_api::sled::SledExpungeParams;
use nexus_types::external_api::sled::SledExpungePowerOffOutcome;
use nexus_types::external_api::sled::SledExpungeRequest;
use nexus_types::external_api::sled::SledExpungeRequestState;
use nexus_types::external_api::sled::SledExpungeResponse;
use nexus_types::external_api::sled::SledExpungeResponseOutcome;
use nexus_types::external_api::sled::SledPolicy;
use nexus_types::external_api::sled::SledProvisionPolicy;
use nexus_types::trust_quorum::TrustQuorumConfigState;
use omicron_common::api::external::ByteCount;
use omicron_sled_agent::sim;
use omicron_sled_agent::sim::SledCpuFamily;
use omicron_uuid_kinds::DatasetUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::VolumeUuid;
use omicron_uuid_kinds::ZpoolUuid;
use sled_hardware_types::BaseboardId;
use sp_sim::Responsiveness;
use sp_sim::SimulatedSp;
use std::collections::BTreeSet;
use std::net::Ipv6Addr;
use std::net::SocketAddrV6;
use std::time::Duration;
use uuid::Uuid;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

/// How long the tests wait for a background task activation to
/// finish, or for a request to leave `waiting_for_rack_membership_change`.
const TASK_TIMEOUT: Duration = Duration::from_secs(60);

/// Returns a control plane builder in which the `sled_expunge`, trust quorum
/// and inventory collection tasks all have a period of an hour. (This is so
/// that the tests can manually activate these tasks, avoiding races with
/// background activations.)
///
/// Note that these tasks can still be activated through other means:
///
/// * They can be implicitly activated by other tasks or by external APIs.
/// * They also run once when Nexus starts.
///
/// The tests in this file are written to not be flaky even if that happens.
///
/// To handle this behavior in a structural fashion (as opposed to merely not
/// making possibly-flaky assertions in tests), we would need a way to configure
/// these (or all) background tasks to only run when explicitly activated. That
/// is different from the `disable` options that some tasks have, because a
/// disabled task doesn't do anything even when a test activates it.
fn builder_with_manual_tasks(test_name: &str) -> ControlPlaneBuilder<'_> {
    ControlPlaneBuilder::new(test_name).customize_nexus_config(&|config| {
        let hour = Duration::from_secs(3600);
        let tasks = &mut config.pkg.background_tasks;
        tasks.sled_expunge.period_secs = hour;
        tasks.trust_quorum.period_secs = hour;
        tasks.inventory.period_secs_collect = hour;
    })
}

async fn sled_expunge(
    client: &ClientTestContext,
    sled_id: SledUuid,
    serial: &str,
) -> Result<SledExpungeResponse, (StatusCode, String)> {
    sled_expunge_with_overrides(
        client,
        sled_id,
        serial,
        SledExpungeLimitOverrides::default(),
    )
    .await
}

async fn sled_expunge_with_overrides(
    client: &ClientTestContext,
    sled_id: SledUuid,
    serial: &str,
    override_limits: SledExpungeLimitOverrides,
) -> Result<SledExpungeResponse, (StatusCode, String)> {
    let url = format!("/v1/system/hardware/sleds/{sled_id}/expunge");
    let body = serde_json::to_value(SledExpungeParams {
        serial: serial.to_string(),
        override_limits,
    })
    .expect("serialized the expunge parameters");
    let response = NexusRequest::new(
        RequestBuilder::new(client, Method::POST, &url)
            .body(Some(&body))
            .expect_status(None),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap_or_else(|error| panic!("sent request to {url}: {error}"));
    if response.status == StatusCode::ACCEPTED {
        Ok(response.parsed_body().unwrap_or_else(|error| {
            panic!("parsed the response from {url}: {error}")
        }))
    } else {
        let error =
            response.parsed_body::<HttpErrorResponseBody>().unwrap_or_else(
                |error| panic!("parsed the error response from {url}: {error}"),
            );
        Err((response.status, error.message))
    }
}

async fn activate_task(cptestctx: &ControlPlaneTestContext, name: &str) {
    let task = activate_background_task_with_timeout(
        &cptestctx.lockstep_client,
        name,
        TASK_TIMEOUT,
    )
    .await;
    let LastResult::Completed(_) = task.last else {
        panic!("{name} completed an activation: {:?}", task.last);
    };
}

fn assert_new_request(
    response: &SledExpungeResponse,
    rack_id: RackUuid,
    sled_id: SledUuid,
    baseboard: &BaseboardId,
    cubby: Option<SledExpungeCubby>,
    version: RackMembershipVersion,
) {
    assert_eq!(
        response.outcome,
        SledExpungeResponseOutcome::Created,
        "{response:?}",
    );
    let request = &response.request;
    assert_eq!(
        *request,
        SledExpungeRequest {
            id: request.id,
            rack_id,
            sled_id,
            baseboard_id: baseboard.clone(),
            status: SledExpungeRequestState::WaitingForRackMembershipChange {
                cubby,
                last_error: None,
            },
            rack_membership_version: version,
            time_created: request.time_created,
            time_modified: request.time_created,
            time_state_updated: request.time_created,
        },
    );
}

// --- Outcomes and abort ---

async fn rack_membership_abort(
    client: &ClientTestContext,
    rack_id: RackUuid,
    version: u64,
) {
    let url = format!(
        "/v1/system/hardware/racks/{rack_id}/membership/abort?version={version}"
    );
    NexusRequest::new(
        RequestBuilder::new(client, Method::POST, &url)
            .expect_status(Some(StatusCode::OK)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap_or_else(|error| panic!("aborted the change at {url}: {error}"));
}

/// Tests new and existing sled expunge requests, and aborted requests.
///
/// In particular:
///
/// * A request is still created when the send to the removal's coordinator
///   fails. (See the comment in `nexus/src/app/sled_expunge_request.rs` about
///   this.)
/// * On retry, the endpoint returns the unfinished request, with the `existing`
///   outcome.
/// * Aborting the removal through `rack_membership_abort`, which activates
///   `sled_expunge`, aborts the request. A new request can be created for it.
#[tokio::test]
async fn test_sled_expunge_outcomes() {
    let cptestctx = builder_with_manual_tasks("test_sled_expunge_outcomes")
        .with_extra_sled_agents(2)
        .start::<omicron_nexus::Server>()
        .await;
    let client = &cptestctx.external_client;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let rack_id = cptestctx.server.server_context().nexus.rack_id();
    let tq = TrustQuorumConfigDriver { opctx: &opctx, datastore, rack_id };

    // Run an inventory collection, then create a sled for one of the epoch 1 TQ
    // members.
    run_inventory_collection(&cptestctx.lockstep_client).await;
    run_inventory_loader(&cptestctx.lockstep_client).await;
    let fake_a =
        commission_fake_trust_quorum_member(&cptestctx).await.baseboard_id;

    let [first, second, target]: [&sim::Server; 3] = cptestctx
        .all_sled_agents()
        .collect::<Vec<_>>()
        .try_into()
        .unwrap_or_else(|_| panic!("the harness runs three sim sleds"));
    let target_id = target.sled_agent.id;
    let target_bb = target.sled_agent.baseboard_id();
    let first_bb = first.sled_agent.baseboard_id();
    let second_bb = second.sled_agent.baseboard_id();
    let serial = target_bb.serial_number.as_str();
    let inventory_cubby =
        SledExpungeCubby { slot: 2, source: SledExpungeCubbySource::Inventory };

    // Set up epoch 2 so that the removal's coordinator is a simulated sled.
    // Nexus picks the removal's coordinator from the members of the new
    // configuration that acked the commit of epoch 2:
    //
    // * The target acks the commit, but the removal takes it out of the
    //   configuration.
    // * The fake member doesn't ack the commit.
    // * The two scrimlets ack the commit, so the coordinator is one of them.
    //
    // Note that the send to that scrimlet fails because sled-agent-sim doesn't
    // currently implement TQ. The request is created anyway, and the TQ removal
    // stays in `Preparing`.
    let with_scrimlets = BTreeSet::from([
        target_bb.clone(),
        first_bb.clone(),
        second_bb.clone(),
        fake_a,
    ]);
    tq.propose(2, 1, &with_scrimlets).await;
    tq.ack_all_prepares(2).await;
    tq.ack_commits(
        2,
        BTreeSet::from([
            target_bb.clone(),
            first_bb.clone(),
            second_bb.clone(),
        ]),
        TrustQuorumConfigState::Committing,
    )
    .await;
    let failed_send = sled_expunge(client, target_id, serial)
        .await
        .expect("created a request");
    assert_new_request(
        &failed_send,
        rack_id,
        target_id,
        &target_bb,
        Some(inventory_cubby),
        RackMembershipVersion(3),
    );
    let removal = tq.config(3).await;
    assert_eq!(removal.state, TrustQuorumConfigState::Preparing);
    assert!(
        [&first_bb, &second_bb].contains(&&removal.coordinator),
        "coordinator {} is a scrimlet",
        removal.coordinator,
    );

    activate_task(&cptestctx, "sled_expunge").await;
    let waiting: SledExpungeRequest = object_get(
        client,
        &format!(
            "{HARDWARE_SLED_EXPUNGE_REQUESTS_URL}/{}",
            failed_send.request.id
        ),
    )
    .await;
    assert_eq!(waiting, failed_send.request, "nothing has changed the request");
    assert_eq!(
        sled_expunge(client, target_id, serial)
            .await
            .expect("retried the request"),
        SledExpungeResponse {
            request: waiting.clone(),
            outcome: SledExpungeResponseOutcome::Existing,
        },
    );

    rack_membership_abort(client, rack_id, 3).await;
    assert_eq!(tq.config(3).await.state, TrustQuorumConfigState::Aborted);
    activate_task(&cptestctx, "sled_expunge").await;
    let aborted: SledExpungeRequest = object_get(
        client,
        &format!("{HARDWARE_SLED_EXPUNGE_REQUESTS_URL}/{}", waiting.id),
    )
    .await;
    assert_eq!(
        aborted,
        SledExpungeRequest {
            status: SledExpungeRequestState::Aborted {
                cubby: Some(inventory_cubby),
                abort_reason: SledExpungeAbortReason::Operator,
                time_completed: aborted.time_modified,
            },
            time_modified: aborted.time_modified,
            time_state_updated: aborted.time_modified,
            ..waiting
        },
    );
    let (.., target_sled) = LookupPath::new(&opctx, datastore)
        .sled_id(target_id)
        .fetch()
        .await
        .expect("looked up the target sled");
    assert_eq!(
        target_sled.policy(),
        SledPolicy::InService {
            provision_policy: SledProvisionPolicy::Provisionable,
        },
    );

    let after_abort = sled_expunge(client, target_id, serial)
        .await
        .expect("created a request after the abort");
    assert_new_request(
        &after_abort,
        rack_id,
        target_id,
        &target_bb,
        Some(inventory_cubby),
        RackMembershipVersion(4),
    );
    assert_ne!(after_abort.request.id, aborted.id);

    cptestctx.teardown().await;
}

// --- Power-off through to expunge ---

/// Performs an end-to-end sled expunge request.
#[tokio::test]
async fn test_sled_expunge_end_to_end() {
    let cptestctx = builder_with_manual_tasks("test_sled_expunge_end_to_end")
        .with_extra_sled_agents(4)
        .start::<omicron_nexus::Server>()
        .await;
    let client = &cptestctx.external_client;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let rack_id = cptestctx.server.server_context().nexus.rack_id();
    let tq = TrustQuorumConfigDriver { opctx: &opctx, datastore, rack_id };

    run_inventory_collection(&cptestctx.lockstep_client).await;
    run_inventory_loader(&cptestctx.lockstep_client).await;
    let fake_a =
        commission_fake_trust_quorum_member(&cptestctx).await.baseboard_id;

    let target = cptestctx
        .all_sled_agents()
        .nth(2)
        .expect("the harness runs a sim sled for cubby 2");
    let target_id = target.sled_agent.id;
    let target_bb = target.sled_agent.baseboard_id();
    assert_eq!(target_bb.serial_number, sim_gimlet_serial(2));
    let inventory_cubby =
        SledExpungeCubby { slot: 2, source: SledExpungeCubbySource::Inventory };

    let members: BTreeSet<_> = cptestctx
        .all_sled_agents()
        .map(|server| server.sled_agent.baseboard_id())
        .chain([fake_a])
        .collect();
    tq.propose(2, 1, &members).await;
    tq.commit(2).await;

    let created = sled_expunge(client, target_id, &target_bb.serial_number)
        .await
        .expect("created a request");
    assert_new_request(
        &created,
        rack_id,
        target_id,
        &target_bb,
        Some(inventory_cubby),
        RackMembershipVersion(3),
    );
    assert_eq!(tq.config(3).await.state, TrustQuorumConfigState::Preparing);
    tq.commit(3).await;

    activate_task(&cptestctx, "sled_expunge").await;
    let done: SledExpungeRequest = object_get(
        client,
        &format!("{HARDWARE_SLED_EXPUNGE_REQUESTS_URL}/{}", created.request.id),
    )
    .await;
    assert_eq!(
        done,
        SledExpungeRequest {
            status: SledExpungeRequestState::Done {
                power_off: SledExpungePowerOffOutcome::PoweredOff {
                    cubby: inventory_cubby,
                },
                time_completed: done.time_modified,
            },
            time_modified: done.time_modified,
            time_state_updated: done.time_modified,
            ..created.request.clone()
        },
    );
    let (.., target_sled) = LookupPath::new(&opctx, datastore)
        .sled_id(target_id)
        .fetch()
        .await
        .expect("looked up the target sled");
    assert_eq!(target_sled.policy(), SledPolicy::Expunged);

    let listed = NexusRequest::iter_collection_authn::<SledExpungeRequest>(
        client,
        HARDWARE_SLED_EXPUNGE_REQUESTS_URL,
        "",
        Some(1),
    )
    .await
    .expect("listed sled expunge requests")
    .all_items;
    assert_eq!(listed, [done]);

    cptestctx.teardown().await;
}

// --- Limit on Crucible resources ---

/// Adds an in-service physical disk to the given sled, with a zpool and a
/// Crucible dataset that hold `num_regions` regions and `num_snapshots` region
/// snapshots.
async fn add_disk_with_crucible_resources(
    opctx: &OpContext,
    datastore: &DataStore,
    sled_id: SledUuid,
    num_regions: u16,
    num_snapshots: u16,
) {
    let disk = PhysicalDisk::from_parts(
        PhysicalDiskUuid::new_v4(),
        String::from("test-vendor"),
        String::from("crucible-limit-disk"),
        String::from("test-model"),
        PhysicalDiskKind::U2,
        sled_id,
    );
    let disk_id = disk.id();
    datastore
        .physical_disk_insert(opctx, disk)
        .await
        .expect("inserted physical disk");
    let zpool_id = ZpoolUuid::new_v4();
    datastore
        .zpool_insert(
            opctx,
            Zpool::new(zpool_id, sled_id, disk_id, ByteCount::from(0).into()),
        )
        .await
        .expect("inserted zpool");
    let dataset_id = DatasetUuid::new_v4();
    datastore
        .crucible_dataset_upsert(CrucibleDataset::new(
            dataset_id,
            zpool_id,
            SocketAddrV6::new(Ipv6Addr::LOCALHOST, 32345, 0, 0),
        ))
        .await
        .expect("inserted Crucible dataset");

    let conn = datastore.pool_connection_for_tests().await.unwrap();
    for port in 0..num_regions {
        use nexus_db_schema::schema::region::dsl;
        diesel::insert_into(dsl::region)
            .values(Region::new(
                dataset_id,
                VolumeUuid::new_v4(),
                ByteCount::from(512).into(),
                1,
                1,
                port,
                false,
            ))
            .execute_async(&*conn)
            .await
            .expect("inserted region");
    }
    for port in 0..num_snapshots {
        datastore
            .region_snapshot_create(RegionSnapshot::new(
                dataset_id,
                Uuid::new_v4(),
                Uuid::new_v4(),
                format!("[::1]:{port}"),
            ))
            .await
            .expect("inserted region snapshot");
    }
}

/// Tests that a sled whose disks hold too many Crucible resources is not
/// expunged unless the operator raises the limit.
#[tokio::test]
async fn test_sled_expunge_crucible_resource_limit() {
    let cptestctx =
        builder_with_manual_tasks("test_sled_expunge_crucible_resource_limit")
            .with_extra_sled_agents(2)
            .start::<omicron_nexus::Server>()
            .await;
    let client = &cptestctx.external_client;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let rack_id = cptestctx.server.server_context().nexus.rack_id();
    let tq = TrustQuorumConfigDriver { opctx: &opctx, datastore, rack_id };

    let collection_id =
        run_inventory_collection(&cptestctx.lockstep_client).await;
    assert_eq!(
        run_inventory_loader(&cptestctx.lockstep_client).await,
        collection_id,
        "the inventory loader loaded the new collection",
    );
    let fake_a =
        commission_fake_trust_quorum_member(&cptestctx).await.baseboard_id;

    let target = cptestctx
        .all_sled_agents()
        .nth(2)
        .expect("the harness runs a sim sled for cubby 2");
    let target_id = target.sled_agent.id;
    let target_bb = target.sled_agent.baseboard_id();
    let serial = target_bb.serial_number.as_str();

    let members: BTreeSet<_> = cptestctx
        .all_sled_agents()
        .map(|server| server.sled_agent.baseboard_id())
        .chain([fake_a])
        .collect();
    tq.propose(2, 1, &members).await;
    tq.commit(2).await;

    // Bring the target sled to one more Crucible resource than the default
    // limit, counting whatever the test harness already put there.
    const DEFAULT_LIMIT: u64 = DEFAULT_MAX_CRUCIBLE_RESOURCES as u64;
    let existing = datastore
        .crucible_resources_on_sled_disks(&opctx, target_id)
        .await
        .expect("counted existing Crucible resources")
        .total();
    let needed = (DEFAULT_LIMIT + 1)
        .checked_sub(existing)
        .expect("the harness put no more than the limit on the sled");
    let num_snapshots = needed / 2;
    let num_regions = needed - num_snapshots;
    add_disk_with_crucible_resources(
        &opctx,
        datastore,
        target_id,
        u16::try_from(num_regions).unwrap(),
        u16::try_from(num_snapshots).unwrap(),
    )
    .await;

    // With the default limit, the request is refused.
    let (status, message) = sled_expunge(client, target_id, serial)
        .await
        .expect_err("refused the request");
    assert_eq!(status, StatusCode::CONFLICT, "{message}");
    assert!(
        message.contains(&format!(
            "hold {} storage regions and region snapshots, which exceeds the \
             limit of {DEFAULT_LIMIT}.",
            DEFAULT_LIMIT + 1
        )),
        "{message}"
    );

    // A limit that is still too low is also refused.
    let (status, message) = sled_expunge_with_overrides(
        client,
        target_id,
        serial,
        SledExpungeLimitOverrides { max_crucible_resources: 10 },
    )
    .await
    .expect_err("refused the request");
    assert_eq!(status, StatusCode::CONFLICT, "{message}");
    assert!(message.contains("exceeds the limit of 10."), "{message}");

    // Neither refusal created a request.
    let listed = NexusRequest::iter_collection_authn::<SledExpungeRequest>(
        client,
        HARDWARE_SLED_EXPUNGE_REQUESTS_URL,
        "",
        None,
    )
    .await
    .expect("listed sled expunge requests")
    .all_items;
    assert!(listed.is_empty(), "{listed:?}");

    // Raising the limit allows the request.
    let created = sled_expunge_with_overrides(
        client,
        target_id,
        serial,
        SledExpungeLimitOverrides {
            max_crucible_resources: DEFAULT_MAX_CRUCIBLE_RESOURCES + 1,
        },
    )
    .await
    .expect("created a request");
    assert_eq!(
        created.outcome,
        SledExpungeResponseOutcome::Created,
        "{created:?}",
    );
    assert_eq!(created.request.sled_id, target_id);

    cptestctx.teardown().await;
}

// --- Sled not in inventory at creation ---

/// Tests the scenario where a sled isn't in inventory at creation time.
#[tokio::test]
async fn test_sled_expunge_absent_at_creation() {
    let cptestctx =
        builder_with_manual_tasks("test_sled_expunge_absent_at_creation")
            .with_extra_sled_agents(2)
            .start::<omicron_nexus::Server>()
            .await;
    let client = &cptestctx.external_client;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let rack_id = cptestctx.server.server_context().nexus.rack_id();
    let tq = TrustQuorumConfigDriver { opctx: &opctx, datastore, rack_id };

    let target_id = SledUuid::new_v4();
    let target = cptestctx
        .add_sled(target_id, sim::SimMode::Explicit, SledCpuFamily::AmdMilan)
        .await;
    let target_bb = target.sled_agent.baseboard_id();
    let serial = target_bb.serial_number.clone();

    let fake_a =
        commission_fake_trust_quorum_member(&cptestctx).await.baseboard_id;
    let members: BTreeSet<_> = cptestctx
        .all_sled_agents()
        .map(|server| server.sled_agent.baseboard_id())
        .chain([target_bb.clone(), fake_a])
        .collect();
    tq.propose(2, 1, &members).await;
    tq.commit(2).await;

    run_inventory_collection(&cptestctx.lockstep_client).await;
    run_inventory_loader(&cptestctx.lockstep_client).await;

    // This shows that sled expunge request creation doesn't contact MGS.
    let simrack = &cptestctx
        .gateway
        .values()
        .next()
        .expect("the harness runs an MGS")
        .simrack;
    for sidecar in &simrack.sidecars {
        sidecar.set_responsiveness(Responsiveness::Unresponsive).await;
    }
    for gateway in cptestctx.gateway.values() {
        let error = gateway
            .client
            .ignition_list()
            .await
            .expect_err("MGS can't list ignition with its sidecar silent");
        assert_eq!(
            error.status(),
            Some(StatusCode::SERVICE_UNAVAILABLE),
            "{error}",
        );
    }
    let created = sled_expunge(client, target_id, &serial)
        .await
        .expect("created a request without MGS");
    assert_new_request(
        &created,
        rack_id,
        target_id,
        &target_bb,
        None,
        RackMembershipVersion(3),
    );
    let retried = sled_expunge(client, target_id, &serial)
        .await
        .expect("retried the request without MGS");
    assert_eq!(
        retried,
        SledExpungeResponse {
            request: created.request.clone(),
            outcome: SledExpungeResponseOutcome::Existing,
        },
    );
    for sidecar in &simrack.sidecars {
        sidecar.set_responsiveness(Responsiveness::Responsive).await;
    }

    tq.commit(3).await;

    activate_task(&cptestctx, "sled_expunge").await;
    let done: SledExpungeRequest = object_get(
        client,
        &format!("{HARDWARE_SLED_EXPUNGE_REQUESTS_URL}/{}", created.request.id),
    )
    .await;
    assert_eq!(
        done,
        SledExpungeRequest {
            status: SledExpungeRequestState::Done {
                power_off: SledExpungePowerOffOutcome::NotFound {
                    last_known_cubby: None,
                },
                time_completed: done.time_modified,
            },
            time_modified: done.time_modified,
            time_state_updated: done.time_modified,
            ..created.request.clone()
        },
    );
    let (.., target_sled) = LookupPath::new(&opctx, datastore)
        .sled_id(target_id)
        .fetch()
        .await
        .expect("looked up the target sled");
    assert_eq!(target_sled.policy(), SledPolicy::Expunged);

    cptestctx.teardown().await;
}
