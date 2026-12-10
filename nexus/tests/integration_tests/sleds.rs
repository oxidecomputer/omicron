// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Tests for APIs against sled-based endpoints.

use dropshot::HttpErrorResponseBody;
use dropshot::test_util::ClientTestContext;
use gateway_client::types::PowerState;
use gateway_test_utils::setup::GatewayTestContext;
use gateway_types::component::SpType;
use http::Method;
use http::StatusCode;
use nexus_db_lookup::LookupPath;
use nexus_db_model::PhysicalDisk as DbPhysicalDisk;
use nexus_db_model::PhysicalDiskKind as DbPhysicalDiskKind;
use nexus_db_model::Sled as DbSled;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::pub_test_utils::trust_quorum::TrustQuorumConfigDriver;
use nexus_lockstep_client::types::LastResult;
use nexus_lockstep_client::types::SledPolicy;
use nexus_lockstep_client::types::SledProvisionPolicy;
use nexus_lockstep_client::types::SledSelector;
use nexus_test_utils::SLED_AGENT_UUID;
use nexus_test_utils::background::activate_background_task_with_timeout;
use nexus_test_utils::background::run_inventory_collection;
use nexus_test_utils::background::run_inventory_loader;
use nexus_test_utils::http_testing::AuthnMode;
use nexus_test_utils::http_testing::NexusRequest;
use nexus_test_utils::http_testing::RequestBuilder;
use nexus_test_utils::resource_helpers::create_default_ip_pools;
use nexus_test_utils::resource_helpers::create_instance;
use nexus_test_utils::resource_helpers::create_project;
use nexus_test_utils::resource_helpers::objects_list_page_authz;
use nexus_test_utils::trust_quorum::commission_fake_trust_quorum_member;
use nexus_test_utils_macros::nexus_test;
use nexus_types::external_api::physical_disk::PhysicalDisk;
use nexus_types::external_api::rack::RackMembershipStatus;
use nexus_types::external_api::sled::Sled;
use nexus_types::external_api::sled::SledInstance;
use nexus_types::internal_api::background::TrustQuorumManagerStatus;
use nexus_types::trust_quorum::TrustQuorumAbortKind;
use nexus_types::trust_quorum::TrustQuorumConfig;
use nexus_types::trust_quorum::TrustQuorumConfigState;
use omicron_common::api::external::LookupType;
use omicron_common::api::external::ResourceType;
use omicron_generation_kinds::GenericGeneration;
use omicron_generation_kinds::SledRegistrationGeneration;
use omicron_sled_agent::sim;
use omicron_sled_agent::sim::SledCpuFamily;
use omicron_test_utils::dev::poll::{CondCheckError, wait_for_condition};
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use sled_hardware_types::BaseboardId;
use sp_sim::GimletPowerState;
use sp_sim::SimulatedSp;
use std::collections::BTreeSet;
use std::str::FromStr;
use std::time::Duration;
use uuid::Uuid;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

pub(crate) async fn sleds_list(
    client: &ClientTestContext,
    sleds_url: &str,
) -> Vec<Sled> {
    objects_list_page_authz::<Sled>(client, sleds_url).await.items
}

async fn physical_disks_list(
    client: &ClientTestContext,
    url: &str,
) -> Vec<PhysicalDisk> {
    objects_list_page_authz::<PhysicalDisk>(client, url).await.items
}

async fn sled_instance_list(
    client: &ClientTestContext,
    url: &str,
) -> Vec<SledInstance> {
    objects_list_page_authz::<SledInstance>(client, url).await.items
}

#[nexus_test(extra_sled_agents = 1)]
async fn test_sleds_list(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    // Verify that there are two sleds to begin with.
    let sleds_url = "/v1/system/hardware/sleds";
    assert_eq!(sleds_list(&client, &sleds_url).await.len(), 2);

    // Now start a few more sled agents.
    let nsleds = 3;
    let mut sas = Vec::with_capacity(nsleds);
    for _ in 0..nsleds {
        sas.push(
            cptestctx
                .add_sled(
                    SledUuid::new_v4(),
                    sim::SimMode::Explicit,
                    SledCpuFamily::AmdMilan,
                )
                .await,
        );
    }

    // List sleds again.
    let sleds_found = sleds_list(&client, &sleds_url).await;
    assert_eq!(sleds_found.len(), nsleds + 2);

    let sledids_found =
        sleds_found.iter().map(|sv| sv.identity.id).collect::<Vec<Uuid>>();
    let mut sledids_found_sorted = sledids_found.clone();
    sledids_found_sorted.sort();
    assert_eq!(sledids_found, sledids_found_sorted);

    // Tear down the agents.
    for sa in sas {
        sa.http_server.close().await.unwrap();
    }
}

#[nexus_test(extra_sled_agents = 1)]
async fn test_physical_disk_create_list_delete(
    cptestctx: &ControlPlaneTestContext,
) {
    let external_client = &cptestctx.external_client;

    // Verify that there are two sleds to begin with.
    let sleds_url = "/v1/system/hardware/sleds";
    assert_eq!(sleds_list(&external_client, &sleds_url).await.len(), 2);

    // The test framework may set up some disks initially.
    let disks_url =
        format!("/v1/system/hardware/sleds/{SLED_AGENT_UUID}/disks");
    let disks_initial = physical_disks_list(&external_client, &disks_url).await;

    // Inject a disk into the database, observe it in the external API
    let nexus = &cptestctx.server.server_context().nexus;
    let datastore = nexus.datastore();
    let sled_id = SledUuid::from_str(&SLED_AGENT_UUID).unwrap();
    let physical_disk = DbPhysicalDisk::from_parts(
        PhysicalDiskUuid::new_v4(),
        "v".into(),
        "s".into(),
        "m".into(),
        DbPhysicalDiskKind::U2,
        sled_id,
    );

    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let _disk_id = datastore
        .physical_disk_insert(&opctx, physical_disk.clone())
        .await
        .expect("Failed to upsert physical disk");

    let disks = physical_disks_list(&external_client, &disks_url).await;
    assert_eq!(disks.len(), disks_initial.len() + 1);
    let new_disk = disks
        .iter()
        .find(|found_disk| {
            found_disk.vendor == "v"
                && found_disk.serial == "s"
                && found_disk.model == "m"
        })
        .expect("did not find the new disk");

    // Delete that disk using the internal API, observe it in the external API
    datastore
        .physical_disk_delete(
            &opctx,
            PhysicalDiskUuid::from_untyped_uuid(new_disk.identity.id),
        )
        .await
        .expect("Failed to upsert physical disk");

    let list = physical_disks_list(&external_client, &disks_url).await;
    assert_eq!(list, disks_initial, "{:#?}", list,);
}

#[nexus_test(extra_sled_agents = 1)]
async fn test_sled_instance_list(cptestctx: &ControlPlaneTestContext) {
    let external_client = &cptestctx.external_client;

    // Verify that there are two sleds to begin with.
    let sleds_url = "/v1/system/hardware/sleds";
    let sleds = sleds_list(&external_client, &sleds_url).await;
    assert_eq!(sleds.len(), 2);

    // Verify that there are no instances on the sleds.
    for sled in &sleds {
        let sled_id = sled.identity.id;
        let instances_url =
            format!("/v1/system/hardware/sleds/{sled_id}/instances");
        assert!(
            sled_instance_list(&external_client, &instances_url)
                .await
                .is_empty()
        );
    }

    // Create an IP pool and project that we'll use for testing.
    create_default_ip_pools(&external_client).await;
    let project = create_project(&external_client, "test-project").await;
    let instance =
        create_instance(&external_client, "test-project", "test-instance")
            .await;

    // Ensure 1 instance was created on a sled
    let sled_instances = wait_for_condition(
        || {
            let sleds = sleds.clone();

            async move {
                let mut total_instances = vec![];

                for sled in &sleds {
                    let sled_id = sled.identity.id;

                    let instances_url = format!(
                        "/v1/system/hardware/sleds/{sled_id}/instances"
                    );

                    let mut sled_instances =
                        sled_instance_list(&external_client, &instances_url)
                            .await;

                    total_instances.append(&mut sled_instances);
                }

                if total_instances.len() == 1 {
                    Ok(total_instances)
                } else {
                    Err(CondCheckError::<()>::NotYet { status: None })
                }
            }
        },
        &std::time::Duration::from_millis(500),
        &std::time::Duration::from_secs(60),
    )
    .await
    .expect("one sled instance");

    assert_eq!(project.identity.name, sled_instances[0].project_name);
    assert_eq!(instance.identity.name, sled_instances[0].name);
}

fn test_opctx(cptestctx: &ControlPlaneTestContext) -> OpContext {
    let datastore = cptestctx.server.server_context().nexus.datastore();
    OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone())
}

async fn fetch_sled(
    cptestctx: &ControlPlaneTestContext,
    opctx: &OpContext,
    sled_id: SledUuid,
) -> DbSled {
    let nexus = &cptestctx.server.server_context().nexus;
    let (.., sled) = nexus
        .sled_lookup(opctx, &sled_id)
        .expect("built a sled lookup")
        .fetch()
        .await
        .unwrap_or_else(|error| panic!("sled {sled_id} has a row: {error}"));
    sled
}

async fn assert_no_sled_row(
    cptestctx: &ControlPlaneTestContext,
    opctx: &OpContext,
    sled_id: SledUuid,
) {
    let nexus = &cptestctx.server.server_context().nexus;
    let result = nexus
        .sled_lookup(opctx, &sled_id)
        .expect("built a sled lookup")
        .fetch()
        .await;
    match result {
        Ok((.., sled)) => {
            panic!("expected no row for sled {sled_id}, found {sled:?}")
        }
        Err(error) => assert_eq!(
            error,
            LookupType::ById(sled_id.into_untyped_uuid())
                .into_not_found(ResourceType::Sled),
        ),
    }
}

fn expect_error_response(
    result: Result<
        nexus_client::ResponseValue<()>,
        nexus_client::Error<nexus_client::types::Error>,
    >,
) -> (StatusCode, nexus_client::types::Error) {
    match result {
        Err(nexus_client::Error::ErrorResponse(response)) => {
            let status = response.status();
            (status, response.into_inner())
        }
        other => panic!("expected an error response from Nexus, got {other:?}"),
    }
}

/// Expunge and decommission a sled that the test registered, so that Nexus
/// background tasks stop contacting its simulated Sled Agent.
///
/// We do this before shutting down the simulated Sled Agent to avoid cross-test
/// contamination where a different service starts up on the same port and makes
/// requests.
async fn expunge_and_decommission(
    cptestctx: &ControlPlaneTestContext,
    opctx: &OpContext,
    sled_id: SledUuid,
) {
    let nexus = &cptestctx.server.server_context().nexus;
    let datastore = nexus.datastore();
    let (authz_sled,) = nexus
        .sled_lookup(opctx, &sled_id)
        .expect("built a sled lookup")
        .lookup_for(authz::Action::Modify)
        .await
        .unwrap_or_else(|e| panic!("looked up sled {sled_id}: {e}"));
    datastore
        .sled_set_policy_to_expunged(opctx, &authz_sled)
        .await
        .unwrap_or_else(|e| panic!("expunged sled {sled_id}: {e}"));
    datastore
        .sled_set_state_to_decommissioned(opctx, &authz_sled)
        .await
        .unwrap_or_else(|e| panic!("decommissioned sled {sled_id}: {e}"));
}

#[nexus_test]
async fn test_sled_agent_put_checks_fetched_identity(
    cptestctx: &ControlPlaneTestContext,
) {
    let opctx = test_opctx(cptestctx);
    let nexus = &cptestctx.server.server_context().nexus;
    let internal_client = cptestctx.internal_client();

    let existing_sled_id = cptestctx.first_sled_id();
    let before = fetch_sled(cptestctx, &opctx, existing_sled_id).await;

    // Simulate a Sled Agent that reports another sled's ID.
    let impostor_sled_id = SledUuid::new_v4();
    let impostor = cptestctx
        .start_unregistered_sled(impostor_sled_id, nexus.rack_id())
        .await;
    assert_no_sled_row(cptestctx, &opctx, impostor_sled_id).await;
    let impostor_address = impostor.http_server.local_addr();
    let mut overwriting_body = impostor.sled_agent_info();
    // Bump the generation to avoid this request being filtered out.
    overwriting_body.generation =
        SledRegistrationGeneration::from(before.sled_agent_gen)
            .next()
            .into_untyped_generation();
    let (status, error) = expect_error_response(
        internal_client
            .sled_agent_put(&existing_sled_id, &overwriting_body)
            .await,
    );
    assert_eq!(
        (status, error.error_code.as_deref(), error.message.as_str()),
        (
            StatusCode::BAD_REQUEST,
            Some("InvalidRequest"),
            format!(
                "sled agent at {impostor_address} reports sled ID \
                 {impostor_sled_id}, which does not match sled ID \
                 {existing_sled_id} in the request path; refusing to \
                 register sled {existing_sled_id} with another sled's \
                 information",
            )
            .as_str(),
        ),
    );
    assert_eq!(
        fetch_sled(cptestctx, &opctx, existing_sled_id).await,
        before,
        "a refused registration must not write the path sled's row",
    );

    // Simulate a sled on a second rack that hasn't joined the fleet yet.
    let other_rack_id = RackUuid::new_v4();
    assert_ne!(other_rack_id, nexus.rack_id());
    let sled_id = SledUuid::new_v4();
    let sim = cptestctx.start_unregistered_sled(sled_id, other_rack_id).await;
    let body = sim.sled_agent_info();

    // This will return a 503 until the rack has been adopted by the fleet.
    let (status, error) = expect_error_response(
        internal_client.sled_agent_put(&sled_id, &body).await,
    );
    assert_eq!(
        (status, error.error_code.as_deref(), error.message.as_str()),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Some("ServiceNotAvailable"),
            "Service Unavailable",
        ),
        "registration of a sled on a rack with no `rack` row should be \
         refused as retryable",
    );
    assert_no_sled_row(cptestctx, &opctx, sled_id).await;

    nexus
        .datastore()
        .rack_insert(&opctx, &nexus_db_model::Rack::new(other_rack_id))
        .await
        .unwrap_or_else(|e| panic!("inserted rack {other_rack_id}: {e}"));

    // Retry this, now that the rack is adopted. This is the happy path.
    internal_client
        .sled_agent_put(&sled_id, &body)
        .await
        .expect("registration of a sled on an adopted rack was accepted");
    assert_eq!(
        fetch_sled(cptestctx, &opctx, sled_id).await.rack_id(),
        other_rack_id,
        "the row should hold the rack ID the sled agent reports, not this \
         Nexus's rack ID {}",
        nexus.rack_id(),
    );

    expunge_and_decommission(cptestctx, &opctx, sled_id).await;
}

async fn expunge_sled(
    client: &nexus_lockstep_client::Client,
    sled_id: SledUuid,
) -> Result<SledPolicy, (StatusCode, String)> {
    match client
        .sled_expunge(&SledSelector { sled: sled_id.into_untyped_uuid() })
        .await
    {
        Ok(response) => Ok(response.into_inner()),
        Err(nexus_lockstep_client::Error::ErrorResponse(response)) => {
            let status = response.status();
            Err((status, response.into_inner().message))
        }
        Err(error) => panic!("unexpected error expunging {sled_id}: {error}"),
    }
}

#[track_caller]
fn assert_rejected_as_member(
    result: Result<SledPolicy, (StatusCode, String)>,
    member_epoch: u64,
    member_state: TrustQuorumConfigState,
) {
    let (status, message) = result.expect_err("expunge was rejected");
    assert_eq!(status, StatusCode::CONFLICT, "message: {message}");
    for expected in [
        "is still a member of the latest trust quorum configuration for rack "
            .to_string(),
        format!("(epoch {member_epoch}, state {member_state:?})"),
    ] {
        assert!(
            message.contains(&expected),
            "message {message:?} contains {expected:?}"
        );
    }
}

#[track_caller]
fn assert_rejected_as_preparing(
    result: Result<SledPolicy, (StatusCode, String)>,
    preparing_epoch: u64,
) {
    let (status, message) = result.expect_err("expunge was rejected");
    assert_eq!(status, StatusCode::CONFLICT, "message: {message}");
    for expected in [
        format!("(epoch {preparing_epoch}, state Preparing) does not include"),
        "has not started committing and can still be aborted".to_string(),
        format!(
            "Wait for the configuration at epoch {preparing_epoch} to start \
             committing, then retry."
        ),
    ] {
        assert!(
            message.contains(&expected),
            "message {message:?} contains {expected:?}"
        );
    }
}

#[nexus_test(extra_sled_agents = 1)]
async fn test_sled_expunge_trust_quorum_gate(
    cptestctx: &ControlPlaneTestContext,
) {
    let lockstep_client = cptestctx.lockstep_client();
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let sled_id = cptestctx.second_sled_id();

    // Run an inventory collection, which will cause the sled's hw_baseboard_id
    // row to be inserted. Then it can be added to the trust quorum.
    run_inventory_collection(&cptestctx.lockstep_client).await;

    let (.., sled) = LookupPath::new(&opctx, datastore)
        .sled_id(sled_id)
        .fetch()
        .await
        .expect("looked up sled");
    let sled_baseboard = BaseboardId {
        part_number: sled.part_number().to_string(),
        serial_number: sled.serial_number().to_string(),
    };
    let tq = TrustQuorumConfigDriver {
        opctx: &opctx,
        datastore,
        rack_id: sled.rack_id(),
    };

    let initial_config = tq.config(1).await;
    assert_eq!(initial_config.state, TrustQuorumConfigState::Committed);
    let others: BTreeSet<_> = initial_config.members.keys().cloned().collect();
    assert!(!others.contains(&sled_baseboard));
    let with_sled: BTreeSet<_> =
        others.iter().cloned().chain([sled_baseboard.clone()]).collect();
    commission_fake_trust_quorum_member(cptestctx).await;

    tq.propose(2, 1, &with_sled).await;
    tq.ack_all_prepares(2).await;
    tq.ack_commits(2, with_sled, TrustQuorumConfigState::Committed).await;

    tq.propose(3, 2, &others).await;
    assert_rejected_as_preparing(
        expunge_sled(&lockstep_client, sled_id).await,
        3,
    );

    tq.abort(3).await;
    assert_rejected_as_member(
        expunge_sled(&lockstep_client, sled_id).await,
        2,
        TrustQuorumConfigState::Committed,
    );

    tq.propose(4, 2, &others).await;
    assert_rejected_as_preparing(
        expunge_sled(&lockstep_client, sled_id).await,
        4,
    );

    tq.ack_all_prepares(4).await;
    assert_eq!(
        expunge_sled(&lockstep_client, sled_id).await,
        Ok(SledPolicy::InService(SledProvisionPolicy::Provisionable)),
    );
}

#[nexus_test]
async fn test_trust_quorum_manager_aborts_config_with_coordinator_not_in_service(
    cptestctx: &ControlPlaneTestContext,
) {
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx = test_opctx(cptestctx);
    let coordinator = commission_fake_trust_quorum_member(cptestctx).await;
    let tq = TrustQuorumConfigDriver {
        opctx: &opctx,
        datastore,
        rack_id: nexus_test_utils::RACK_UUID,
    };
    let members: BTreeSet<_> = tq.config(1).await.members.into_keys().collect();

    tq.propose(2, 1, &members).await;
    expunge_and_decommission(cptestctx, &opctx, coordinator.sled_id).await;

    let task = activate_background_task_with_timeout(
        &cptestctx.lockstep_client,
        "trust_quorum_manager",
        // This timeout is well beyond the trust quorum manager's 15s sled-agent
        // client timeout.
        Duration::from_secs(60),
    )
    .await;
    let LastResult::Completed(completed) = task.last else {
        panic!("trust_quorum_manager completed an activation: {:?}", task.last);
    };
    let details = completed.details;
    match serde_json::from_value::<TrustQuorumManagerStatus>(details.clone())
        .expect("parsed trust_quorum_manager details")
    {
        TrustQuorumManagerStatus::PerRackStatus { errors, .. } => {
            assert_eq!(errors, Vec::<String>::new(), "details: {details}");
        }
        TrustQuorumManagerStatus::Error(error) => {
            panic!("trust_quorum_manager activation failed: {error}")
        }
    }
    let config = tq.config(2).await;
    assert_eq!(
        (config.state, config.abort_kind, config.abort_reason),
        (
            TrustQuorumConfigState::Aborted,
            Some(TrustQuorumAbortKind::CoordinatorNotInService),
            Some(format!(
                "Coordinator {} is no longer an in-service sled in rack {}; \
                 aborted by the trust quorum background task.",
                coordinator.baseboard_id, tq.rack_id
            )),
        ),
        "activation details: {details}",
    );
}

async fn rack_membership_abort(
    client: &ClientTestContext,
    rack_id: RackUuid,
    version: Option<u64>,
    old_api_version: Option<semver::Version>,
) -> Result<serde_json::Value, (StatusCode, String)> {
    let url = match version {
        None => format!("/v1/system/hardware/racks/{rack_id}/membership/abort"),
        Some(version) => format!(
            "/v1/system/hardware/racks/{rack_id}/membership/abort\
             ?version={version}"
        ),
    };
    let mut request = RequestBuilder::new(client, Method::POST, &url);
    if let Some(old_api_version) = old_api_version {
        request = request.header(
            omicron_common::api::VERSION_HEADER,
            old_api_version.to_string(),
        );
    }
    let response = NexusRequest::new(request)
        .authn_as(AuthnMode::PrivilegedUser)
        .execute()
        .await
        .unwrap_or_else(|error| {
            panic!("sent rack membership abort request to {url}: {error}")
        });
    if response.status == StatusCode::OK {
        Ok(response.parsed_body().expect("parsed rack membership status"))
    } else {
        let error = response
            .parsed_body::<dropshot::HttpErrorResponseBody>()
            .expect("parsed error response body");
        Err((response.status, error.message))
    }
}

#[track_caller]
fn assert_abort_returned(
    result: Result<serde_json::Value, (StatusCode, String)>,
    config: &TrustQuorumConfig,
) {
    assert_eq!(config.state, TrustQuorumConfigState::Aborted);
    assert_eq!(config.abort_kind, Some(TrustQuorumAbortKind::Operator));
    let expected =
        serde_json::to_value(RackMembershipStatus::from(config.clone()))
            .expect("serialized rack membership status");
    assert_eq!(result.expect("abort succeeded"), expected);
}

#[nexus_test]
async fn test_rack_membership_abort_version(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.new(o!()), datastore.clone());
    let rack_id = cptestctx.server.server_context().nexus.rack_id();
    let tq = TrustQuorumConfigDriver { opctx: &opctx, datastore, rack_id };
    let abort = |version: Option<u64>| {
        rack_membership_abort(client, rack_id, version, None)
    };

    let initial_config = tq.config(1).await;
    assert_eq!(initial_config.state, TrustQuorumConfigState::Committed);
    let members: BTreeSet<_> = initial_config.members.keys().cloned().collect();
    commission_fake_trust_quorum_member(cptestctx).await;
    tq.propose(2, 1, &members).await;

    assert_eq!(
        abort(Some(1)).await.expect_err("aborting a committed config fails"),
        (
            StatusCode::CONFLICT,
            format!(
                "Cannot abort the trust quorum configuration at epoch 1 for \
                 rack {rack_id}: it is already committed and can no longer be \
                 aborted."
            ),
        ),
    );

    let result = abort(Some(2)).await;
    assert_abort_returned(result, &tq.config(2).await);

    tq.propose(3, 1, &members).await;
    let result = rack_membership_abort(
        client,
        rack_id,
        Some(2),
        Some(nexus_external_api::VERSION_UNADOPTED_RACK_LIST),
    )
    .await;
    assert_abort_returned(result, &tq.config(3).await);
}

async fn sled_reboot_error_message(
    cptestctx: &ControlPlaneTestContext,
    sled_id: SledUuid,
    status: StatusCode,
) -> String {
    let error: HttpErrorResponseBody = NexusRequest::expect_failure(
        &cptestctx.external_client,
        status,
        Method::POST,
        &format!("/v1/system/hardware/sleds/{sled_id}/reboot"),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute_and_parse_unwrap()
    .await;
    error.message
}

/// Finds the slot of the simulated gimlet with the given serial number.
///
/// Callers can pass any of the test's simulated MGS instances, because in a
/// `nexus_test` they all share one simulated rack.
async fn sim_gimlet_slot(gateway: &GatewayTestContext, serial: &str) -> u16 {
    for (slot, gimlet) in gateway.simrack.gimlets.iter().enumerate() {
        if gimlet.state().await.serial_number == serial {
            return u16::try_from(slot).expect("slot fits in a u16");
        }
    }
    panic!("some simulated gimlet has serial {serial}");
}

#[nexus_test(extra_sled_agents = 1)]
async fn test_sled_reboot(cptestctx: &ControlPlaneTestContext) {
    let opctx = test_opctx(cptestctx);
    let sled_id = cptestctx.second_sled_id();
    let sled = fetch_sled(cptestctx, &opctx, sled_id).await;

    run_inventory_collection(&cptestctx.lockstep_client).await;
    run_inventory_loader(&cptestctx.lockstep_client).await;

    let gateway =
        cptestctx.gateway.values().next().expect("test has a simulated MGS");
    let slot = sim_gimlet_slot(gateway, sled.serial_number()).await;
    let mut power_state_rx = gateway.simrack.gimlets[usize::from(slot)]
        .power_state_rx()
        .expect("simulated gimlet has a power state");
    power_state_rx.mark_unchanged();

    NexusRequest::new(
        RequestBuilder::new(
            &cptestctx.external_client,
            Method::POST,
            &format!("/v1/system/hardware/sleds/{sled_id}/reboot"),
        )
        .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("rebooted the sled");

    // A simulated SP reset moves the host to A2 and back to A0, so the watch
    // channel for the power state sees a change.
    assert!(
        power_state_rx.has_changed().expect("simulated gimlet is running"),
        "the simulated SP was reset",
    );
    let power_state = *power_state_rx.borrow();
    match power_state {
        GimletPowerState::A0(_) => {}
        GimletPowerState::A2 => {
            panic!("the simulated sled is back in A0 after its reset")
        }
    }
}

#[nexus_test(extra_sled_agents = 1)]
async fn test_sled_reboot_refuses_powered_off_sled(
    cptestctx: &ControlPlaneTestContext,
) {
    let opctx = test_opctx(cptestctx);
    let sled_id = cptestctx.second_sled_id();
    let sled = fetch_sled(cptestctx, &opctx, sled_id).await;

    run_inventory_collection(&cptestctx.lockstep_client).await;
    run_inventory_loader(&cptestctx.lockstep_client).await;

    let gateway =
        cptestctx.gateway.values().next().expect("test has a simulated MGS");
    let slot = sim_gimlet_slot(gateway, sled.serial_number()).await;
    gateway
        .client
        .sp_power_state_set(&SpType::Sled, slot, PowerState::A2)
        .await
        .expect("powered off the simulated sled");

    assert_eq!(
        sled_reboot_error_message(cptestctx, sled_id, StatusCode::CONFLICT)
            .await,
        format!(
            "cannot reboot sled {sled_id}: it is powered off (power state \
             A2), and resetting its SP would power it on"
        ),
    );
}

#[nexus_test(extra_sled_agents = 1)]
async fn test_sled_reboot_refuses_expunged_sled(
    cptestctx: &ControlPlaneTestContext,
) {
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx = test_opctx(cptestctx);
    let sled_id = cptestctx.second_sled_id();
    let (authz_sled, ..) = LookupPath::new(&opctx, datastore)
        .sled_id(sled_id)
        .lookup_for(authz::Action::Modify)
        .await
        .expect("looked up sled");
    datastore
        .sled_set_policy_to_expunged(&opctx, &authz_sled)
        .await
        .expect("expunged sled");

    assert_eq!(
        sled_reboot_error_message(cptestctx, sled_id, StatusCode::CONFLICT)
            .await,
        format!("cannot reboot sled {sled_id}: it has been expunged"),
    );
}
