// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use super::endpoints::HARDWARE_SLED_EXPUNGE_REQUESTS_URL;
use dropshot::HttpError;
use dropshot::HttpErrorResponseBody;
use dropshot::test_util::ClientTestContext;
use gateway_test_utils::setup::sim_gimlet_serial;
use http::Method;
use http::StatusCode;
use iddqd::id_ord_map;
use nexus_db_lookup::LookupPath;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::pub_test_utils::trust_quorum::TrustQuorumConfigDriver;
use nexus_lockstep_client::types::LastResult;
use nexus_test_utils::ControlPlaneBuilder;
use nexus_test_utils::background::activate_background_task_with_timeout;
use nexus_test_utils::background::run_inventory_collection;
use nexus_test_utils::http_testing::AuthnMode;
use nexus_test_utils::http_testing::NexusRequest;
use nexus_test_utils::http_testing::RequestBuilder;
use nexus_test_utils::resource_helpers::object_get;
use nexus_test_utils::trust_quorum::commission_fake_trust_quorum_member;
use nexus_types::external_api::rack::RackMembershipVersion;
use nexus_types::external_api::sled::SledExpungeCubby;
use nexus_types::external_api::sled::SledExpungeCubbySource;
use nexus_types::external_api::sled::SledExpungeParams;
use nexus_types::external_api::sled::SledExpungePowerOffOutcome;
use nexus_types::external_api::sled::SledExpungeRequest;
use nexus_types::external_api::sled::SledExpungeRequestDisposition;
use nexus_types::external_api::sled::SledExpungeRequestState;
use nexus_types::external_api::sled::SledExpungeResponse;
use nexus_types::external_api::sled::SledPolicy;
use nexus_types::external_api::sled::SledProvisionPolicy;
use nexus_types::sled_expunge::CubbyUnidentified;
use nexus_types::sled_expunge::RackScanCubbyUnidentified;
use nexus_types::sled_expunge::SledExpungeRefusal;
use nexus_types::sled_expunge::SledExpungeUnidentifiedCubbies;
use nexus_types::sled_expunge::UnidentifiedCubby;
use nexus_types::trust_quorum::TrustQuorumConfigState;
use omicron_sled_agent::sim;
use omicron_sled_agent::sim::SledCpuFamily;
use omicron_test_utils::dev::poll::CondCheckError;
use omicron_test_utils::dev::poll::wait_for_condition;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledUuid;
use sled_hardware_types::BaseboardId;
use sp_sim::Responsiveness;
use sp_sim::SimulatedSp;
use std::collections::BTreeSet;
use std::time::Duration;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

// TODO-RAINCLAUDE: How long the tests wait for a background task activation to
// finish. `activate_background_task` waits for 10 seconds. An activation of
// `sled_expunge` that powers a sled off through MGS can take longer than that
// on a loaded machine.
const TASK_ACTIVATION_TIMEOUT: Duration = Duration::from_secs(60);

// TODO-RAINCLAUDE: Returns a control plane builder in which the `sled_expunge`,
// trust quorum and inventory collection tasks have a period of an hour. The
// tests activate these tasks themselves. With the default periods, a periodic
// activation in the middle of a test could change the state that the test is
// about to check.
fn builder(test_name: &str) -> ControlPlaneBuilder<'_> {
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
    let url = format!("/v1/system/hardware/sleds/{sled_id}/expunge");
    let body =
        serde_json::to_value(SledExpungeParams { serial: serial.to_string() })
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
        TASK_ACTIVATION_TIMEOUT,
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
        response.disposition,
        SledExpungeRequestDisposition::Created,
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
            status: SledExpungeRequestState::WaitingForTrustQuorum {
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

// --- Dispositions and abort ---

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

// TODO-RAINCLAUDE: Waits for a request to leave `waiting_for_trust_quorum`, and
// returns the request as it is then.
//
// This is for a step in which Nexus itself activates `sled_expunge`, as
// `rack_membership_abort` does. The test doesn't activate the task through the
// lockstep API in that step, so it has no activation of its own to wait for.
// Waiting for the task's last activation to complete could be satisfied by an
// earlier activation. Polling the request can't make that mistake.
async fn wait_for_request_to_leave_waiting(
    client: &ClientTestContext,
    id: SledExpungeRequestUuid,
) -> SledExpungeRequest {
    wait_for_condition(
        || async {
            let request: SledExpungeRequest = object_get(
                client,
                &format!("{HARDWARE_SLED_EXPUNGE_REQUESTS_URL}/{id}"),
            )
            .await;
            match request.status {
                SledExpungeRequestState::WaitingForTrustQuorum { .. } => {
                    Err(CondCheckError::<()>::NotYet { status: None })
                }
                SledExpungeRequestState::PoweringOff { .. }
                | SledExpungeRequestState::Expunging { .. }
                | SledExpungeRequestState::Done { .. }
                | SledExpungeRequestState::Aborted { .. }
                | SledExpungeRequestState::Failed { .. } => Ok(request),
            }
        },
        &Duration::from_millis(50),
        &TASK_ACTIVATION_TIMEOUT,
    )
    .await
    .unwrap_or_else(|error| {
        panic!("request {id} left waiting_for_trust_quorum: {error:?}")
    })
}

// TODO-RAINCLAUDE: This test covers both dispositions of `sled_expunge`, and
// then an aborted request. It shows that:
// * A request is still created when the send to the removal's coordinator
//   fails.
// * A retry returns the unfinished request, with the `existing` disposition.
// * Aborting the removal through `rack_membership_abort`, which activates
//   `sled_expunge`, aborts the request. The sled stays provisionable, and a
//   new request can be created for it.
//
// No sim sled answers trust quorum requests, because the sim sled agent returns
// a 405 for them. So apart from the abort, the tests in this file drive trust
// quorum configs through the datastore.
#[tokio::test]
async fn test_sled_expunge_dispositions() {
    let cptestctx = builder("test_sled_expunge_dispositions")
        .with_extra_sled_agents(2)
        .start::<omicron_nexus::Server>()
        .await;
    let client = &cptestctx.external_client;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let rack_id = cptestctx.server.server_context().nexus.rack_id();
    let tq = TrustQuorumConfigDriver { opctx: &opctx, datastore, rack_id };

    // TODO-RAINCLAUDE: This runs an inventory collection, then gives a sled
    // row to a fake trust quorum member taken from the epoch 1 config.
    //
    // The tests in this file need the fake member to propose epoch 2. The
    // coordinator of a new config must have committed the last committed
    // config, which at this point is epoch 1, and the sim sleds aren't members
    // of epoch 1. The coordinator must also have an in-service sled row, which
    // is why the fake member gets one.
    run_inventory_collection(&cptestctx.lockstep_client).await;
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

    // TODO-RAINCLAUDE: Only the two scrimlets and the target ack the commit of
    // epoch 2. A coordinator must have acked the commit of the last committed
    // config, and the target is the sled being removed, so the removal's
    // coordinator is one of the scrimlets.
    //
    // The send to the coordinator fails, because the sim sled agent returns a
    // 405. The request is created anyway, and its removal stays in
    // `Preparing`.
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
            disposition: SledExpungeRequestDisposition::Existing,
        },
    );

    rack_membership_abort(client, rack_id, 3).await;
    assert_eq!(tq.config(3).await.state, TrustQuorumConfigState::Aborted);
    let aborted = wait_for_request_to_leave_waiting(client, waiting.id).await;
    assert_eq!(
        aborted,
        SledExpungeRequest {
            status: SledExpungeRequestState::Aborted {
                cubby: Some(inventory_cubby),
                abort_reason: "Aborted via API request".to_string(),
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

// TODO-RAINCLAUDE: This test follows one request from creation, through the
// power-off, to the sled being expunged. Then it lists the requests.
//
// The send to the removal's coordinator fails, because no member answers trust
// quorum requests (see `test_sled_expunge_dispositions`). So the test commits
// the removal itself, through the datastore.
#[tokio::test]
async fn test_sled_expunge_end_to_end() {
    let cptestctx = builder("test_sled_expunge_end_to_end")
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

    // TODO-RAINCLAUDE: The page size is one expunge request. There is one
    // request to list, so the listing has to fetch a second page to find out
    // that it is finished, which exercises the endpoint's pagination.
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

// --- Where the sled is at creation ---

// TODO-RAINCLAUDE: This test shows that creation's live scan finds a sled that
// is missing from the latest inventory collection, but whose SP still answers
// in a powered cubby. The new request records the live scan as the source of
// its cubby.
#[tokio::test]
async fn test_sled_expunge_live_scan_at_creation() {
    let mut cptestctx = builder("test_sled_expunge_live_scan_at_creation")
        .with_extra_sled_agents(2)
        .start::<omicron_nexus::Server>()
        .await;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let rack_id = cptestctx.server.server_context().nexus.rack_id();
    let tq = TrustQuorumConfigDriver { opctx: &opctx, datastore, rack_id };

    run_inventory_collection(&cptestctx.lockstep_client).await;
    let fake_a =
        commission_fake_trust_quorum_member(&cptestctx).await.baseboard_id;

    let target = cptestctx.sled_agents.remove(2);
    let target_id = target.sled_agent_id();
    let target_bb = target.sled_agent().baseboard_id();
    assert_eq!(target_bb.serial_number, sim_gimlet_serial(2));

    let members: BTreeSet<_> = cptestctx
        .all_sled_agents()
        .map(|server| server.sled_agent.baseboard_id())
        .chain([target_bb.clone(), fake_a])
        .collect();
    tq.propose(2, 1, &members).await;
    tq.commit(2).await;

    // TODO-RAINCLAUDE: This leaves the target out of the next inventory
    // collection, while its SP can still be reached afterwards. That is the
    // case the live scan is for.
    //
    // * Cubby 2's SP is silent while the collection runs, so the collection
    //   doesn't have it, and creation can't take the cubby from inventory. The
    //   SP answers again right after the collection, so it answers the live
    //   scan's `sp_get`.
    // * The target's sled agent is stopped for good. If the collection still
    //   had the sled agent without its SP, creation would refuse with a 409
    //   and would not run the live scan.
    //
    // Nothing activates another collection before the create call. Blueprint
    // execution triggers a collection each time it runs, but it is disabled in
    // tests. `builder` sets the collection period to an hour. A new sled agent
    // registering with Nexus also triggers a collection, and none does that
    // here.
    target.teardown().await;
    let simrack = &cptestctx
        .gateway
        .values()
        .next()
        .expect("the harness runs an MGS")
        .simrack;
    simrack.gimlets[2].set_responsiveness(Responsiveness::Unresponsive).await;
    run_inventory_collection(&cptestctx.lockstep_client).await;
    simrack.gimlets[2].set_responsiveness(Responsiveness::Responsive).await;

    let created = sled_expunge(
        &cptestctx.external_client,
        target_id,
        &target_bb.serial_number,
    )
    .await
    .expect("created a request");
    assert_new_request(
        &created,
        rack_id,
        target_id,
        &target_bb,
        Some(SledExpungeCubby {
            slot: 2,
            source: SledExpungeCubbySource::LiveScan,
        }),
        RackMembershipVersion(3),
    );

    cptestctx.teardown().await;
}

// TODO-RAINCLAUDE: This test follows a request for a sled that is in no sled
// cubby, from creation through to the sled being expunged.
//
// The sled added here has a sled agent but no SP in the simulated rack. Until
// its sled agent is stopped, the latest collection has the sled agent without
// an SP. So the test first checks that creation refuses that case with a 409.
#[tokio::test]
async fn test_sled_expunge_absent_at_creation() {
    let cptestctx = builder("test_sled_expunge_absent_at_creation")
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

    let collection_id =
        run_inventory_collection(&cptestctx.lockstep_client).await;
    assert_eq!(
        sled_expunge(client, target_id, &serial).await,
        Err((
            StatusCode::CONFLICT,
            HttpError::from(
                SledExpungeRefusal::SpNotInInventory {
                    sled_id: target_id,
                    collection_id,
                }
                .into_error()
            )
            .external_message,
        )),
    );

    target
        .http_server
        .close()
        .await
        .expect("shut down the target's sled agent server");
    let simrack = &cptestctx
        .gateway
        .values()
        .next()
        .expect("the harness runs an MGS")
        .simrack;
    simrack.gimlets[2].set_responsiveness(Responsiveness::Unresponsive).await;
    run_inventory_collection(&cptestctx.lockstep_client).await;
    // TODO-RAINCLAUDE: Neither text shows the SP's error string, so the
    // error string here can be anything.
    let cubby_2_unidentified =
        SledExpungeUnidentifiedCubbies::new(id_ord_map! {
            UnidentifiedCubby {
                slot: 2,
                reason: RackScanCubbyUnidentified::ReadFailed {
                    reason: CubbyUnidentified::SpUnreachable {
                        error: String::new(),
                    },
                },
            },
        })
        .expect("one unidentified cubby is a non-empty set");
    assert_eq!(
        sled_expunge(client, target_id, &serial).await,
        Err((
            StatusCode::CONFLICT,
            HttpError::from(
                SledExpungeRefusal::CubbiesUnidentified {
                    sled_id: target_id,
                    cubbies: cubby_2_unidentified,
                }
                .into_error()
            )
            .external_message,
        )),
    );

    // TODO-RAINCLAUDE: This shows that creation counts a cubby as identified
    // when the latest collection has its baseboard, even if its SP no longer
    // answers. Cubby 2's SP answers while the collection runs, so the
    // collection has its baseboard. The SP goes silent again before the create
    // call. The request is still created, without the 409 above.
    simrack.gimlets[2].set_responsiveness(Responsiveness::Responsive).await;
    run_inventory_collection(&cptestctx.lockstep_client).await;
    simrack.gimlets[2].set_responsiveness(Responsiveness::Unresponsive).await;
    let created = sled_expunge(client, target_id, &serial)
        .await
        .expect("created a request");
    assert_new_request(
        &created,
        rack_id,
        target_id,
        &target_bb,
        None,
        RackMembershipVersion(3),
    );

    // TODO-RAINCLAUDE: This shows that a retry of the unfinished request
    // doesn't need MGS. Both sidecars are made silent, so neither MGS can list
    // ignition, and the retry still succeeds.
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
    let retried = sled_expunge(client, target_id, &serial)
        .await
        .expect("retried the request without MGS");
    assert_eq!(
        retried,
        SledExpungeResponse {
            request: created.request.clone(),
            disposition: SledExpungeRequestDisposition::Existing,
        },
    );
    for sidecar in &simrack.sidecars {
        sidecar.set_responsiveness(Responsiveness::Responsive).await;
    }
    simrack.gimlets[2].set_responsiveness(Responsiveness::Responsive).await;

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
