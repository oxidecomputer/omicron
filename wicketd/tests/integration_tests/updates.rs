// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Tests for wicketd updates.

use std::{
    collections::BTreeSet, process::ExitCode, sync::Arc, time::Duration,
};

use super::setup::{
    WicketdTestContext, assert_client_error_message, wait_for_sled0_progress,
};
use camino::Utf8Path;
use camino_tempfile::Utf8TempDir;
use clap::Parser;
use gateway_messages::SpPort;
use gateway_test_utils::setup as gateway_setup;
use http::StatusCode;
use iddqd::{IdOrdMap, id_ord_map};
use installinator::HOST_PHASE_2_FILE_NAME;
use maplit::btreeset;
use omicron_common::update::{
    MupdateOverrideInfo, OmicronInstallManifest, OmicronInstallManifestSource,
};
use omicron_test_utils::dev::poll::{CondCheckError, wait_for_condition};
use omicron_uuid_kinds::{InternalZpoolUuid, MupdateUuid};
use oxide_update_engine_types::spec::SerializableError;
use semver::Version;
use sled_agent_config_reconciler::{
    InternalDiskDetails, InternalDisksReceiver, InternalDisksWithBootDisk,
};
use sled_agent_resolvable_files::ZoneImageSourceResolver;
use sled_agent_types::disk::DiskIdentity;
use sled_agent_types::resolvable_files::MupdateOverrideNonBootResult;
use sled_storage::config::MountConfig;
use tokio::sync::oneshot;
use tufaceous::{Repository, edit::RepositoryEditor};
use tufaceous_artifact::KnownArtifactTags;
use wicket::OutputKind;
use wicket_cli_types::rack_update::{RackUpdateStateRollup, RackUpdateStatus};
use wicket_common::{
    inventory::{SpIdentifier, SpType},
    rack_update::StartUpdateOptions,
    update_events::{StepEventKind, UpdateComponent},
};
use wicketd::{RunningUpdateState, StartUpdateError};
use wicketd_client::types::{
    GetInventoryParams, GetInventoryResponse, StartUpdateParams,
};
use wicketd_commission_types_versions::latest::update::{
    self, AbortUpdateParams, ClearUpdateStateParams, ClearUpdateStateResponse,
    StepOutcome, UpdateStepStatus, UpdateTargets,
};
use wicketd_commission_types_versions::{v1, v4};

/// The list of zone file names defined in Tufaceous's `FAKE_ZONES`.
static FAKE_NON_SEMVER_ZONE_FILE_NAMES: &[&str] = &[
    "clickhouse.tar.gz",
    "clickhouse_keeper.tar.gz",
    "clickhouse_server.tar.gz",
    "cockroachdb.tar.gz",
    "crucible.tar.gz",
    "crucible_pantry.tar.gz",
    "external_dns.tar.gz",
    "internal_dns.tar.gz",
    "ntp.tar.gz",
    "nexus.tar.gz",
    "oximeter.tar.gz",
];

#[tokio::test]
async fn test_updates() {
    let gateway = gateway_setup::test_setup("test_updates", SpPort::One).await;
    let wicketd_testctx = WicketdTestContext::setup(gateway).await;
    let log = wicketd_testctx.log();

    let zip_bytes = RepositoryEditor::fake(Version::new(1, 0, 0))
        .unwrap()
        .finish()
        .await
        .unwrap()
        .generate_root()
        .sign()
        .await
        .unwrap()
        .write_zip(Vec::new(), chrono::Utc::now())
        .await
        .unwrap();
    wicketd_testctx
        .commission_client
        .put_repository(zip_bytes)
        .await
        .expect("bytes read and archived");

    let target_sp = SpIdentifier { typ: SpType::Sled, slot: 0 };

    // Ensure wicketd knows our target_sp (which is simulated) is online and
    // available to update.
    let resp = wicketd_testctx
        .wicketd_client
        .get_inventory(&GetInventoryParams { force_refresh: vec![target_sp] })
        .await
        .expect("failed to get inventory");
    match resp.into_inner() {
        GetInventoryResponse::Response { inventory, .. } => {
            let mut found = false;
            for sp in &inventory
                .mgs
                .as_ref()
                .expect("Should have MGS inventory")
                .inventory
                .sps
            {
                if sp.id == target_sp {
                    assert!(sp.state.is_some(), "no state for target SP");
                    found = true;
                    break;
                }
            }
            assert!(
                found,
                "did not find SP {target_sp:?} in inventory {inventory:?}"
            );
        }
        GetInventoryResponse::Unavailable => {
            panic!("wicketd inventory is unavailable")
        }
    }

    let expected_repository = v1::update::RepositoryDescription {
        system_version: Some(Version::new(1, 0, 0)),
    };

    {
        // Before starting, the repository should be present, no SP should
        // have progress, and the state should be NotStarted.
        let status = get_rack_update_status(&wicketd_testctx, &[])
            .await
            .expect_exit_code(EXIT_CODE_NOT_STARTED);
        assert_eq!(
            status.update_progress.repository, expected_repository,
            "the uploaded repository's system version appears in status"
        );
        assert_eq!(
            status.rollup(),
            RackUpdateStateRollup::NotStarted,
            "no update started yet"
        );
        assert!(
            status.update_progress.sps.is_empty(),
            "no SP progress before update starts"
        );
    }

    // Now, try starting the update on SP 0.
    let options = StartUpdateOptions::default();
    let params = StartUpdateParams {
        targets: UpdateTargets::single(target_sp),
        options,
    };
    wicketd_testctx
        .wicketd_client
        .post_start_update(&params)
        .await
        .expect("update started successfully");

    const POLL_INTERVAL: Duration = Duration::from_millis(100);

    let terminal_event = 'outer: loop {
        let output = get_rack_update_status(&wicketd_testctx, &[]).await;
        let rollup = output.status.rollup();
        let expected_exit_code = match rollup {
            // wicketd puts an empty event buffer in place before
            // post_start_update returns, so an early poll can legitimately
            // report `NotStarted`. This is a transient state.
            RackUpdateStateRollup::NotStarted => EXIT_CODE_NOT_STARTED,
            RackUpdateStateRollup::InProgress => EXIT_CODE_IN_PROGRESS,
            RackUpdateStateRollup::Failed => EXIT_CODE_FAILED,
            RackUpdateStateRollup::Completed
            | RackUpdateStateRollup::Aborted => {
                panic!("unexpected rollup during update: {rollup:?}")
            }
        };
        output.expect_exit_code(expected_exit_code);

        if rollup == RackUpdateStateRollup::NotStarted {
            tokio::time::sleep(POLL_INTERVAL).await;
            continue;
        }

        let event_report = wicketd_testctx
            .wicketd_client
            .get_update_sp(&target_sp.typ, target_sp.slot)
            .await
            .expect("get_update_sp successful")
            .into_inner();

        slog::debug!(log, "received event report"; "event_report" => ?event_report);

        for event in event_report.step_events {
            if let StepEventKind::ExecutionFailed { .. } = event.kind {
                break 'outer event;
            }
        }

        tokio::time::sleep(POLL_INTERVAL).await;
    };

    match terminal_event.kind {
        StepEventKind::ExecutionFailed { failed_step, .. } => {
            // TODO: obviously we shouldn't stop here, get past more of the
            // update process in this test.
            assert_eq!(failed_step.info.component, UpdateComponent::Host);
        }
        other => {
            panic!("unexpected terminal event kind: {other:?}");
        }
    }

    {
        // After the failure, status should reflect Failed for sled 0.
        let status = get_rack_update_status(&wicketd_testctx, &[])
            .await
            .expect_exit_code(EXIT_CODE_FAILED);
        assert_eq!(status.rollup(), RackUpdateStateRollup::Failed);
        let sled0 = status
            .update_progress
            .sps
            .get(&target_sp)
            .expect("sled 0 should appear in update progress");
        let v4::update::UpdateState::Failed { message, elapsed } =
            &sled0.progress.state
        else {
            panic!("sled 0 should be Failed: {:?}", sled0.progress.state);
        };
        assert_eq!(
            message, "Get host type: Unknown host type i86pc",
            "the failed SP carries the folded operator-facing message",
        );
        assert!(
            elapsed.is_some(),
            "a failure reported by the engine (not inferred) records elapsed time",
        );

        let (description, step_message, step_causes) = sled0
            .progress
            .steps
            .iter()
            .find_map(|step| match &step.status {
                v1::update::UpdateStepStatus::Failed { message, causes } => {
                    Some((&step.description, message, causes))
                }
                v1::update::UpdateStepStatus::NotStarted
                | v1::update::UpdateStepStatus::Running { progress: _ }
                | v1::update::UpdateStepStatus::Completed { outcome: _ }
                | v1::update::UpdateStepStatus::Aborted { message: _ }
                | v1::update::UpdateStepStatus::WillNotBeRun { reason: _ } => {
                    None
                }
            })
            .expect("a failed SP has a failed top-level step");
        assert_eq!(
            description, "Get host type",
            "the failed step is the one named in the rollup message",
        );
        assert_eq!(
            step_message, "Unknown host type i86pc",
            "the failed step carries the error on its own",
        );
        assert_eq!(
            step_causes,
            &Vec::<String>::new(),
            "this failure has no causes below the message",
        );

        // If we filter to sled 0 only, still show Failed.
        let filtered =
            get_rack_update_status(&wicketd_testctx, &["--sled", "0"])
                .await
                .expect_exit_code(EXIT_CODE_FAILED);
        assert_eq!(
            filtered.rollup(),
            RackUpdateStateRollup::Failed,
            "selecting the failed sled still reports a failed rack update",
        );
        assert_eq!(
            filtered.update_progress.sps,
            id_ord_map! { sled0.clone() },
            "selecting sled 0 leaves exactly sled 0's (terminal, so unchanged) \
             progress",
        );

        // If we filter to sled 1 (not part of the update), show NotStarted and
        // no SP progress.
        let filtered =
            get_rack_update_status(&wicketd_testctx, &["--sled", "1"])
                .await
                .expect_exit_code(EXIT_CODE_NOT_STARTED);
        assert_eq!(
            filtered.rollup(),
            RackUpdateStateRollup::NotStarted,
            "a sled with no update of its own rolls up to not started",
        );
        assert!(
            filtered.update_progress.sps.is_empty(),
            "sled 1 was never updated, so no progress survives the selection",
        );
    }

    // The commission API will report this as a Failed progress entry carrying a
    // non-empty operator message.
    let entry = wait_for_sled0_progress(
        &wicketd_testctx,
        "sled 0 reached Failed",
        |p| matches!(p.progress.state, update::UpdateState::Failed { .. }),
    )
    .await;
    // Assert the failure message:
    //
    // * The step that fails is "Get host type".
    // * The step fails because the simulated gimlet reports model
    //   "i86pc" (`FAKE_GIMLET_MODEL`), which is not a known Oxide host
    //   type.
    let update::UpdateState::Failed { message, elapsed } =
        &entry.progress.state
    else {
        panic!("sled 0 reached Failed: {:?}", entry.progress.state);
    };
    assert_eq!(
        message, "Get host type: Unknown host type i86pc",
        "the failed update carries the expected operator-facing message",
    );
    assert!(
        elapsed.is_some(),
        "a failure reported by the engine (not inferred) records elapsed time",
    );

    // Try starting the update again -- this should fail because we require that
    // update state is cleared before starting a new one.
    {
        let error = wicketd_testctx
            .wicketd_client
            .post_start_update(&params)
            .await
            .expect_err(
                "post_start_update should fail \
                 since update data is already present",
            );
        let error_str = error.to_string();
        assert!(
            // Errors lose type information across the OpenAPI boundary, so
            // sadly we have to match on the error string.
            error_str.contains("existing update data found"),
            "unexpected error: {error_str}"
        );
    }

    // Try aborting the update via the wicket CLI -- this should fail because
    // the update has already finished.
    {
        let args = vec!["rack-update", "abort", "--sled", "0,1"];
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let output = OutputKind::Captured {
            log: wicketd_testctx.log().clone(),
            stdout: &mut stdout,
            stderr: &mut stderr,
        };

        let error =
            wicket::exec_with_args(wicketd_testctx.wicketd_addrs, args, output)
                .await
                .expect_err("aborting a finished update fails");
        let error_str = format!("{error:#}");
        assert!(
            error_str.contains("error aborting update for sled 0")
                && error_str.contains("update task already finished"),
            "unexpected error: {error_str}"
        );
    }

    // Try clearing the update via the wicket CLI.
    {
        let args = vec![
            "rack-update",
            "clear",
            "--sled",
            "0,1",
            "--message-format",
            "json",
        ];
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let output = OutputKind::Captured {
            log: wicketd_testctx.log().clone(),
            stdout: &mut stdout,
            stderr: &mut stderr,
        };

        wicket::exec_with_args(wicketd_testctx.wicketd_addrs, args, output)
            .await
            .expect("wicket rack-update clear failed");

        // stdout should contain a JSON object.
        let response: Result<ClearUpdateStateResponse, SerializableError> =
            serde_json::from_slice(&stdout).expect("stdout is valid JSON");
        assert_eq!(
            response.expect("expected Ok response"),
            ClearUpdateStateResponse {
                cleared: btreeset![SpIdentifier { typ: SpType::Sled, slot: 0 }],
                no_update_data: btreeset![SpIdentifier {
                    typ: SpType::Sled,
                    slot: 1
                }],
            }
        );
    }

    {
        // After clearing, status should show NotStarted and no SP progress. The
        // uploaded repository should be unaffected by the clear.
        let status = get_rack_update_status(&wicketd_testctx, &[])
            .await
            .expect_exit_code(EXIT_CODE_NOT_STARTED);
        assert_eq!(
            status.rollup(),
            RackUpdateStateRollup::NotStarted,
            "update state cleared"
        );
        assert!(
            status.update_progress.sps.is_empty(),
            "no SP progress should be present"
        );
        assert_eq!(
            status.update_progress.repository, expected_repository,
            "the repository should be unaffected by the clear"
        );
    }

    // Check to see that the update state for SP 0 was cleared.
    let event_report = wicketd_testctx
        .wicketd_client
        .get_update_sp(&target_sp.typ, target_sp.slot)
        .await
        .expect("get_update_sp successful")
        .into_inner();
    assert!(
        event_report.step_events.is_empty(),
        "update state should be cleared (instead got {:?}",
        event_report
    );

    wicketd_testctx.teardown().await;
}

// Expected exit codes for `rack-update status`.
const EXIT_CODE_COMPLETED: u8 = 0;
const EXIT_CODE_NOT_STARTED: u8 = 4;
const EXIT_CODE_IN_PROGRESS: u8 = 5;
const EXIT_CODE_FAILED: u8 = 6;

struct RackUpdateStatusOutput {
    exit_code: ExitCode,
    status: RackUpdateStatus,
}

impl RackUpdateStatusOutput {
    #[track_caller]
    fn expect_exit_code(self, expected: u8) -> RackUpdateStatus {
        assert_eq!(
            self.exit_code,
            ExitCode::from(expected),
            "rack-update status should exit with code {expected}"
        );
        self.status
    }
}

async fn get_rack_update_status(
    wicketd_testctx: &WicketdTestContext,
    extra_args: &[&str],
) -> RackUpdateStatusOutput {
    let args: Vec<&str> = ["rack-update", "status", "--json"]
        .into_iter()
        .chain(extra_args.iter().copied())
        .collect();
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let output = OutputKind::Captured {
        log: wicketd_testctx.log().clone(),
        stdout: &mut stdout,
        stderr: &mut stderr,
    };
    let exit_code =
        wicket::exec_with_args(wicketd_testctx.wicketd_addrs, args, output)
            .await
            .expect("wicket rack-update status ran");
    let status =
        oxide_versioned_envelope::read_json::<RackUpdateStatus>(&stdout)
            .expect("rack-update status --json output is a rack-update status")
            .into_value();
    RackUpdateStatusOutput { exit_code, status }
}

#[tokio::test]
async fn test_installinator_fetch() {
    let gateway = gateway_setup::test_setup(
        "test_installinator_fetch_no_installinator_document",
        SpPort::One,
    )
    .await;
    let wicketd_testctx = WicketdTestContext::setup(gateway).await;

    let zip_bytes = RepositoryEditor::fake(Version::new(1, 0, 0))
        .unwrap()
        .finish()
        .await
        .unwrap()
        .generate_root()
        .sign()
        .await
        .unwrap()
        .write_zip(Vec::new(), chrono::Utc::now())
        .await
        .unwrap();
    wicketd_testctx
        .commission_client
        .put_repository(zip_bytes)
        .await
        .expect("bytes read and archived");

    let repo = wicketd_testctx
        .server
        .artifact_store
        .current_repository()
        .expect("we just uploaded a repository, so there should be a plan");

    installinator_fetch_impl(&wicketd_testctx, &repo).await;

    wicketd_testctx.teardown().await;
}

async fn installinator_fetch_impl(
    wicketd_testctx: &WicketdTestContext,
    repo: &Repository,
) {
    let log = wicketd_testctx.log();
    let temp_dir = Utf8TempDir::new().expect("temp dir created");

    let installinator_doc_hash = repo
        .artifacts()
        .get_only(&KnownArtifactTags::InstallinatorDocument)
        .unwrap()
        .hash;
    assert!(
        wicketd_testctx
            .server
            .artifact_store
            .contains_installinator_artifact(installinator_doc_hash),
        "installinator document ID found by hash"
    );

    let installinator_doc_hash = installinator_doc_hash.to_string();

    // Tell the installinator to download artifacts from that location.
    let peers_list = format!(
        "list:[{}]:{}",
        wicketd_testctx.artifact_addr.ip(),
        wicketd_testctx.artifact_addr.port()
    );

    // Create a new update ID and register it. This is required to ensure the
    // installinator reaches completion.
    let mupdate_id = MupdateUuid::new_v4();
    let start_receiver =
        wicketd_testctx.server.ipr_update_tracker.register(mupdate_id);

    // Process the receiver rather than dropping it, since dropping it causes
    // 410 Gone errors.
    let recv_handle = tokio::task::spawn(async move {
        let mut receiver =
            start_receiver.await.expect("start_receiver succeeded");
        while receiver.changed().await.is_ok() {
            // TODO: do something with the reports?
        }
    });

    // Simulate a couple of zpools.
    let boot_zpool = InternalZpoolUuid::new_v4();
    let non_boot_zpool = InternalZpoolUuid::new_v4();
    let a_path = temp_dir.path().join("pool/int").join(boot_zpool.to_string());
    let b_path =
        temp_dir.path().join("pool/int").join(non_boot_zpool.to_string());

    let update_id_str = mupdate_id.to_string();

    let mut args = vec![
        "installinator",
        "install",
        "--mechanism",
        peers_list.as_str(),
        "--update-id",
        update_id_str.as_str(),
        a_path.as_str(),
        b_path.as_str(),
        "--data-link0",
        "cxgbe0",
        "--data-link1",
        "cxgbe1",
    ];

    // Pass in the installinator document hash
    args.extend(["--installinator-doc", installinator_doc_hash.as_str()]);

    let args = installinator::InstallinatorApp::try_parse_from(args)
        .expect("installinator args parsed successfully");

    args.exec(&log.new(slog::o!("crate" => "installinator")))
        .await
        .expect("installinator succeeded");

    // Check that the update status is marked as closed.
    assert_eq!(
        wicketd_testctx.server.ipr_update_tracker.update_state(mupdate_id),
        Some(RunningUpdateState::Closed),
        "update should be marked as closed at the end of the run"
    );

    // Check that the host and control plane artifacts were downloaded
    // correctly.
    //
    // The control plane zone names here are defined in Tufaceous's `FAKE_ZONES`
    // which we have a copy of above.
    for file_name in [HOST_PHASE_2_FILE_NAME.to_owned()].into_iter().chain(
        FAKE_NON_SEMVER_ZONE_FILE_NAMES.iter().map(|z| format!("install/{z}")),
    ) {
        let a_path = a_path.join(&file_name);
        assert!(a_path.is_file(), "{a_path} was written out");

        let b_path = b_path.join(&file_name);
        assert!(b_path.is_file(), "{b_path} was written out");
    }

    // Ensure that the MUPdate override files were written correctly.
    //
    // In the mode where we specify a destination directory to write to,
    // the install dataset translates to "<dest-path>/install".
    let b_override_path =
        a_path.join("install").join(MupdateOverrideInfo::FILE_NAME);
    assert!(b_override_path.is_file(), "{b_override_path} was written out");

    // Ensure that the MUPdate override file can be parsed.
    let a_override_bytes = std::fs::read(b_override_path)
        .expect("mupdate override file successfully read");
    let a_override_info =
        serde_json::from_slice::<MupdateOverrideInfo>(&a_override_bytes)
            .expect("mupdate override file successfully deserialized");

    // Ensure that the B path also had the same file written out.
    let b_override_path =
        b_path.join("install").join(MupdateOverrideInfo::FILE_NAME);
    assert!(b_override_path.is_file(), "{b_override_path} was written out");

    // Ensure that the MUPdate override file can be parsed.
    let b_override_bytes = std::fs::read(b_override_path)
        .expect("mupdate override file successfully read");
    let b_override_info =
        serde_json::from_slice::<MupdateOverrideInfo>(&b_override_bytes)
            .expect("mupdate override file successfully deserialized");

    assert_eq!(
        a_override_info, b_override_info,
        "mupdate override info matches across A and B drives",
    );

    // Ensure that the zone manifest can be parsed.
    let a_manifest_path =
        a_path.join("install").join(OmicronInstallManifest::ZONES_FILE_NAME);
    let a_manifest_bytes = std::fs::read(a_manifest_path)
        .expect("zone manifest file successfully read");
    let a_zone_manifest =
        serde_json::from_slice::<OmicronInstallManifest>(&a_manifest_bytes)
            .expect("zone manifest file successfully deserialized");

    // Check that the source was correctly specified and that the mupdate ID
    // matches.
    assert_eq!(
        a_zone_manifest.source,
        OmicronInstallManifestSource::Installinator { mupdate_id },
        "mupdate ID matches",
    );

    // Check that the images are present in the zone set.
    for file_name in FAKE_NON_SEMVER_ZONE_FILE_NAMES {
        assert!(
            a_zone_manifest.files.contains_key(file_name),
            "{file_name} is present in the zone set"
        );
    }

    // Ensure that the B path also had the same file written out.
    let b_manifest_path =
        b_path.join("install").join(OmicronInstallManifest::ZONES_FILE_NAME);
    assert!(b_manifest_path.is_file(), "{b_manifest_path} was written out");
    // Ensure that the zone manifest can be parsed.
    let b_override_bytes = std::fs::read(b_manifest_path)
        .expect("zone manifest file successfully read");
    let b_zone_manifest =
        serde_json::from_slice::<OmicronInstallManifest>(&b_override_bytes)
            .expect("zone manifest file successfully deserialized");

    assert_eq!(
        a_zone_manifest, b_zone_manifest,
        "zone manifests match across A and B drives"
    );

    // Ensure that the measurement manifest can be parsed.
    let a_manifest_path = a_path
        .join("install")
        .join("measurements")
        .join(OmicronInstallManifest::MEASUREMENT_FILE_NAME);
    let a_manifest_bytes = std::fs::read(a_manifest_path)
        .expect("measurement manifest file successfully read");
    let a_measurement_manifest =
        serde_json::from_slice::<OmicronInstallManifest>(&a_manifest_bytes)
            .expect("measurement manifest file successfully deserialized");

    // Ensure that the B path also had the same file written out.
    let b_manifest_path = b_path
        .join("install")
        .join("measurements")
        .join(OmicronInstallManifest::MEASUREMENT_FILE_NAME);
    assert!(b_manifest_path.is_file(), "{b_manifest_path} was written out");
    // Ensure that the measurement manifest can be parsed.
    let b_override_bytes = std::fs::read(b_manifest_path)
        .expect("zone manifest file successfully read");
    let b_measurement_manifest =
        serde_json::from_slice::<OmicronInstallManifest>(&b_override_bytes)
            .expect("measurement manifest file successfully deserialized");

    assert_eq!(
        a_measurement_manifest, b_measurement_manifest,
        "measurement manifests match across A and B drives"
    );

    // Run sled-agent-zone-images against these paths, and ensure that the
    // mupdate override is correctly picked up. Pick zpool1 arbitrarily as the
    // boot zpool.
    let internal_disks =
        make_internal_disks(temp_dir.path(), boot_zpool, &[non_boot_zpool]);
    let image_resolver = ZoneImageSourceResolver::new(&log, internal_disks);

    // Ensure that the resolver picks up the zone manifest and mupdate override.
    let status = image_resolver.status();
    eprintln!("status: {:#?}", status);

    // Zone manifest:
    let zone_manifest_status = status.zone_manifest;
    let result = zone_manifest_status
        .boot_disk_result
        .expect("zone manifest successful");
    assert!(result.is_valid(), "zone manifest: boot disk result is valid");
    assert_eq!(
        result.manifest, a_zone_manifest,
        "zone manifest: manifest matches a_manifest"
    );

    let non_boot_result = zone_manifest_status
        .non_boot_disk_metadata
        .get(&non_boot_zpool)
        .expect("non-boot disk result should be present");
    assert!(
        non_boot_result.result.is_valid(),
        "zone manifest: non-boot disk result is valid"
    );

    // Mupdate override:
    let override_status = status.mupdate_override;

    let info = override_status
        .boot_disk_override
        .expect("mupdate override successful")
        .expect("mupdate override present");
    assert_eq!(
        info, a_override_info,
        "mupdate override: info matches a_override_info"
    );

    let non_boot_status = override_status
        .non_boot_disk_overrides
        .get(&non_boot_zpool)
        .expect("non-boot disk status should be present");
    assert_eq!(
        non_boot_status.result,
        MupdateOverrideNonBootResult::MatchesPresent,
        "mupdate override: non-boot disk status matches present",
    );

    recv_handle.await.expect("recv_handle succeeded");
}

#[tokio::test]
async fn test_update_races() {
    let gateway = gateway_setup::test_setup(
        "test_artifact_upload_while_updating",
        SpPort::One,
    )
    .await;
    let wicketd_testctx = WicketdTestContext::setup(gateway).await;

    let zip_bytes = RepositoryEditor::fake(Version::new(1, 0, 0))
        .unwrap()
        .finish()
        .await
        .unwrap()
        .generate_root()
        .sign()
        .await
        .unwrap()
        .write_zip(Vec::new(), chrono::Utc::now())
        .await
        .unwrap();
    wicketd_testctx
        .commission_client
        .put_repository(zip_bytes.clone())
        .await
        .expect("bytes read and archived");

    // Also check that the repository is available via the commissioning API,
    // and that there's no progress there yet.
    let repo = wicketd_testctx
        .commission_client
        .get_repository()
        .await
        .expect("get_repository succeeded")
        .into_inner();
    assert_eq!(
        repo.system_version,
        Some("1.0.0".parse().unwrap()),
        "system version from the fake manifest"
    );

    let progress = wicketd_testctx
        .commission_client
        .get_update_progress()
        .await
        .expect("get_update_progress succeeded")
        .into_inner();
    assert_eq!(
        progress,
        update::GetUpdateProgressResponse {
            repository: update::RepositoryDescription {
                system_version: Some(Version::new(1, 0, 0)),
            },
            sps: IdOrdMap::new(),
        },
        "progress reports the system version from the fake manifest and no \
         updates yet",
    );
    assert_eq!(
        progress.repository, repo,
        "GET /update-progress and GET /repository agree on the repository",
    );

    // Now start an update.
    let sp = SpIdentifier { slot: 0, typ: SpType::Sled };
    let sps = UpdateTargets::single(sp);

    let (sender, receiver) = oneshot::channel();
    wicketd_testctx
        .server
        .update_tracker
        .start_fake_update(sps.clone(), receiver)
        .await
        .expect("start_fake_update successful");

    // An update is now running. Try uploading the repository again -- this time
    // it should fail.
    wicketd_testctx
        .commission_client
        .put_repository(zip_bytes.clone())
        .await
        .expect_err("failed because update is currently running");

    // Also try starting another fake update, which should fail -- we don't let updates be started
    // if there's current update state.
    {
        let (_, receiver) = oneshot::channel();
        let err = wicketd_testctx
            .server
            .update_tracker
            .start_fake_update(sps, receiver)
            .await
            .expect_err("start_fake_update failed while update is running");
        assert_eq!(err.len(), 1, "one error returned: {err:?}");
        assert_eq!(
            err.first().unwrap(),
            &StartUpdateError::ExistingUpdates(vec![sp])
        );
    }

    // Clearing a target whose update is still running (here, it is
    // deterministically blocked on the oneshot channel passed into
    // start_fake_update) is rejected with a 400 naming the in-progress target.
    let running = ClearUpdateStateParams {
        targets: UpdateTargets::single(SpIdentifier {
            typ: SpType::Sled,
            slot: 0,
        }),
    };
    let err = wicketd_testctx
        .commission_client
        .post_clear_update_state(&running)
        .await
        .expect_err("clearing a running update is rejected");
    assert_client_error_message(
        &err,
        StatusCode::BAD_REQUEST,
        "targets are currently being updated",
    );

    // Check that the commission API reports sled 0 as Running with reasonable
    // step counts while the fake update is running.
    let entry = wait_for_sled0_progress(
        &wicketd_testctx,
        "sled 0 reached Running with its single step running",
        |p| {
            matches!(p.progress.state, update::UpdateState::Running { .. })
                && p.progress.innermost_running_steps().count() == 1
        },
    )
    .await;
    let update::UpdateState::Running { elapsed: first_elapsed } =
        entry.progress.state
    else {
        panic!("sled 0 rolls up to Running: {:?}", entry.progress.state);
    };
    assert_eq!(
        entry.progress.steps.len(),
        1,
        "the fake update has one top-level step: {:?}",
        entry.progress.steps,
    );
    let running: Vec<_> = entry.progress.innermost_running_steps().collect();
    assert_eq!(
        running.len(),
        1,
        "exactly one running step in the tree: {running:?}",
    );
    assert!(
        running[0].description.contains("Fake step"),
        "running step is the fake step: {}",
        running[0].description,
    );

    // The elapsed time must monotonically increase while the update stays
    // blocked.
    let later = wait_for_sled0_progress(
        &wicketd_testctx,
        "sled 0 still Running",
        |p| matches!(p.progress.state, update::UpdateState::Running { .. }),
    )
    .await;
    let update::UpdateState::Running { elapsed: later_elapsed } =
        later.progress.state
    else {
        panic!("sled 0 still rolls up to Running: {:?}", later.progress.state);
    };
    assert!(
        later_elapsed >= first_elapsed,
        "elapsed monotonically increases: {later_elapsed:?} >= {first_elapsed:?}",
    );

    // Unblock the update, letting it run to completion.
    let (final_sender, final_receiver) = oneshot::channel();
    sender.send(final_sender).expect("receiver kept open by update engine");
    final_receiver.await.expect("update engine completed successfully");

    let event_buffer = wicketd_testctx
        .wicketd_client
        .get_update_sp(&SpType::Sled, 0)
        .await
        .expect("received event buffer successfully");
    let last_event =
        event_buffer.step_events.last().expect("at least one event");
    assert!(
        matches!(last_event.kind, StepEventKind::ExecutionCompleted { .. }),
        "last event is execution completed: {last_event:#?}"
    );

    // Check that the commission API reports the fake update as having
    // completed.
    let entry = wait_for_sled0_progress(
        &wicketd_testctx,
        "sled 0 reached Completed",
        |p| matches!(p.progress.state, update::UpdateState::Completed { .. }),
    )
    .await;
    let update::UpdateState::Completed { elapsed } = entry.progress.state
    else {
        panic!("sled 0 reached Completed: {:?}", entry.progress.state);
    };
    assert!(
        elapsed.is_some_and(|elapsed| elapsed >= later_elapsed),
        "a reported completion records elapsed time at least as large as \
         the last running observation ({later_elapsed:?}): {elapsed:?}",
    );
    assert_eq!(
        entry.progress.steps,
        vec![update::UpdateStep {
            description: "Fake step that waits for receiver to resolve"
                .to_string(),
            status: UpdateStepStatus::Completed {
                outcome: StepOutcome::Success { message: None },
            },
            children: Vec::new(),
        }],
        "the fake update completes with its single clean step",
    );

    // The update has already run to completion above, so this returns the
    // completed state without any further waiting.
    {
        let status = get_rack_update_status(&wicketd_testctx, &[])
            .await
            .expect_exit_code(EXIT_CODE_COMPLETED);
        assert_eq!(
            status.rollup(),
            RackUpdateStateRollup::Completed,
            "the completed fake update rolls up to completed",
        );
    }

    // Try aborting sleds 0 and 1 -- this should fail at sled 0 because its
    // update has already completed.
    let sled0_and_1 = AbortUpdateParams {
        targets: UpdateTargets::new(btreeset! {
            SpIdentifier { typ: SpType::Sled, slot: 0 },
            SpIdentifier { typ: SpType::Sled, slot: 1 },
        })
        .unwrap(),
        message: None,
    };
    let err = wicketd_testctx
        .commission_client
        .post_abort_update(&sled0_and_1)
        .await
        .expect_err("aborting a completed update is rejected");
    assert_client_error_message(
        &err,
        StatusCode::BAD_REQUEST,
        "error aborting update for sled 0: update task already finished",
    );

    // Try aborting sled 1 -- this should fail because it never had an update.
    let sled1 = AbortUpdateParams {
        targets: UpdateTargets::single(SpIdentifier {
            typ: SpType::Sled,
            slot: 1,
        }),
        message: None,
    };
    let err = wicketd_testctx
        .commission_client
        .post_abort_update(&sled1)
        .await
        .expect_err("aborting a target with no update is rejected");
    assert_client_error_message(
        &err,
        StatusCode::BAD_REQUEST,
        "error aborting update for sled 1: update task not started",
    );

    // sled 0's update completed, so it reports as cleared and no_update_data is
    // empty.
    let sled0_id = SpIdentifier { typ: SpType::Sled, slot: 0 };
    let params =
        ClearUpdateStateParams { targets: UpdateTargets::single(sled0_id) };
    let response = wicketd_testctx
        .commission_client
        .post_clear_update_state(&params)
        .await
        .expect("clearing sled 0 succeeded")
        .into_inner();
    assert_eq!(
        response,
        ClearUpdateStateResponse {
            cleared: std::iter::once(sled0_id).collect(),
            no_update_data: BTreeSet::new(),
        },
        "clearing sled 0 reports exactly sled 0 as cleared",
    );

    // sled 1 never had an update, so it reports under no_update_data with
    // nothing cleared.
    let sled1_id = SpIdentifier { typ: SpType::Sled, slot: 1 };
    let params =
        ClearUpdateStateParams { targets: UpdateTargets::single(sled1_id) };
    let response = wicketd_testctx
        .commission_client
        .post_clear_update_state(&params)
        .await
        .expect("clearing sled 1 succeeded")
        .into_inner();
    assert_eq!(
        response,
        ClearUpdateStateResponse {
            cleared: BTreeSet::new(),
            no_update_data: std::iter::once(sled1_id).collect(),
        },
        "clearing sled 1 reports it as having no update data",
    );

    let progress = wicketd_testctx
        .commission_client
        .get_update_progress()
        .await
        .expect("get_update_progress succeeded")
        .into_inner();
    assert_eq!(
        progress,
        update::GetUpdateProgressResponse {
            repository: update::RepositoryDescription {
                system_version: Some(Version::new(1, 0, 0)),
            },
            sps: IdOrdMap::new(),
        },
        "update progress cleared for sled 0, and the repository left in place",
    );

    let event_buffer = wicketd_testctx
        .wicketd_client
        .get_update_sp(&SpType::Sled, 0)
        .await
        .expect("received event buffer successfully");
    assert!(
        event_buffer.step_events.is_empty(),
        "event buffer cleared for sled 0: {event_buffer:#?}"
    );

    // Run a second fake update to completion so the event buffer is populated
    // again -- otherwise the re-upload check below would be vacuous now that
    // the clear emptied the buffer.
    let sps = UpdateTargets::single(sp);
    let (sender, receiver) = oneshot::channel();
    wicketd_testctx
        .server
        .update_tracker
        .start_fake_update(sps, receiver)
        .await
        .expect("start_fake_update successful");
    let (final_sender, final_receiver) = oneshot::channel();
    sender.send(final_sender).expect("receiver kept open by update engine");
    final_receiver.await.expect("update engine completed successfully");

    let event_buffer = wicketd_testctx
        .wicketd_client
        .get_update_sp(&SpType::Sled, 0)
        .await
        .expect("received event buffer successfully");
    assert!(
        !event_buffer.step_events.is_empty(),
        "event buffer populated by the second update: {event_buffer:#?}"
    );

    // Try uploading the repository again -- since no updates are running, this
    // should succeed.
    wicketd_testctx
        .commission_client
        .put_repository(zip_bytes)
        .await
        .expect("no updates currently running");

    // Now that a new repository is uploaded, the event buffer should be wiped
    // clean.
    let event_buffer = wicketd_testctx
        .wicketd_client
        .get_update_sp(&SpType::Sled, 0)
        .await
        .expect("received event buffer successfully");
    assert!(
        event_buffer.step_events.is_empty(),
        "event buffer is empty: {event_buffer:#?}"
    );

    let progress = wicketd_testctx
        .commission_client
        .get_update_progress()
        .await
        .expect("get_update_progress succeeded")
        .into_inner();
    assert_eq!(
        progress,
        update::GetUpdateProgressResponse {
            repository: update::RepositoryDescription {
                system_version: Some(Version::new(1, 0, 0)),
            },
            sps: IdOrdMap::new(),
        },
        "uploading a repository clears update progress",
    );

    wicketd_testctx.teardown().await;
}

#[tokio::test]
async fn test_abort_update() {
    let gateway =
        gateway_setup::test_setup("test_abort_update", SpPort::One).await;
    let wicketd_testctx = WicketdTestContext::setup(gateway).await;

    let zip_bytes = RepositoryEditor::fake(Version::new(1, 0, 0))
        .unwrap()
        .finish()
        .await
        .unwrap()
        .generate_root()
        .sign()
        .await
        .unwrap()
        .write_zip(Vec::new(), chrono::Utc::now())
        .await
        .unwrap();
    wicketd_testctx
        .commission_client
        .put_repository(zip_bytes)
        .await
        .expect("bytes read and archived");

    // Start a fake update on sled 0 that stalls until `_sender` is used, which
    // it never is.
    let sled0 = SpIdentifier { typ: SpType::Sled, slot: 0 };
    let (_sender, receiver) = oneshot::channel();
    wicketd_testctx
        .server
        .update_tracker
        .start_fake_update(UpdateTargets::single(sled0), receiver)
        .await
        .expect("start_fake_update successful");
    wait_for_sled0_progress(&wicketd_testctx, "sled 0 reached Running", |p| {
        matches!(p.progress.state, update::UpdateState::Running { .. })
    })
    .await;

    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let output = OutputKind::Captured {
        log: wicketd_testctx.log().clone(),
        stdout: &mut stdout,
        stderr: &mut stderr,
    };
    let args =
        vec!["rack-update", "abort", "--sled", "0", "--message", "stalled"];
    wicket::exec_with_args(wicketd_testctx.wicketd_addrs, args, output)
        .await
        .expect("wicket rack-update abort succeeded");

    // Check that the progress reports the abort, including the CLI's message.
    let entry = wait_for_sled0_progress(
        &wicketd_testctx,
        "sled 0 reached Aborted",
        |p| matches!(p.progress.state, update::UpdateState::Aborted { .. }),
    )
    .await;
    let update::UpdateState::Aborted { message, .. } = entry.progress.state
    else {
        panic!("sled 0 rolls up to Aborted: {:?}", entry.progress.state);
    };
    assert!(
        message.contains("stalled"),
        "abort message is reported in progress: {message}",
    );

    // Clear the aborted update's state. The update task can briefly outlive
    // the abort, so retry while the clear is rejected.
    let params =
        ClearUpdateStateParams { targets: UpdateTargets::single(sled0) };
    let response = wait_for_condition(
        || async {
            wicketd_testctx
                .commission_client
                .post_clear_update_state(&params)
                .await
                .map(|response| response.into_inner())
                .map_err(|_| CondCheckError::<()>::NotYet { status: None })
        },
        &Duration::from_millis(50),
        &Duration::from_secs(30),
    )
    .await
    .expect("clearing the aborted update succeeded");
    assert_eq!(
        response.cleared,
        btreeset! { sled0 },
        "clearing reports sled 0 as cleared",
    );

    // Stall another update and abort it through the commissioning API, which
    // supplies a default message when the caller gives none.
    let (_sender, receiver) = oneshot::channel();
    wicketd_testctx
        .server
        .update_tracker
        .start_fake_update(UpdateTargets::single(sled0), receiver)
        .await
        .expect("start_fake_update successful");
    wait_for_sled0_progress(&wicketd_testctx, "sled 0 reached Running", |p| {
        matches!(p.progress.state, update::UpdateState::Running { .. })
    })
    .await;
    wicketd_testctx
        .commission_client
        .post_abort_update(&AbortUpdateParams {
            targets: UpdateTargets::single(sled0),
            message: None,
        })
        .await
        .expect("aborting through the commissioning API succeeded");
    let entry = wait_for_sled0_progress(
        &wicketd_testctx,
        "sled 0 reached Aborted",
        |p| matches!(p.progress.state, update::UpdateState::Aborted { .. }),
    )
    .await;
    let update::UpdateState::Aborted { message, .. } = entry.progress.state
    else {
        panic!("sled 0 rolls up to Aborted: {:?}", entry.progress.state);
    };
    assert!(
        message.contains("Aborted via commissioning API"),
        "the default abort message is reported in progress: {message}",
    );

    wicketd_testctx.teardown().await;
}

fn make_internal_disks(
    root: &Utf8Path,
    boot_zpool: InternalZpoolUuid,
    other_zpools: &[InternalZpoolUuid],
) -> InternalDisksWithBootDisk {
    let fake_from_zpool = |zpool: InternalZpoolUuid, is_boot_disk: bool| {
        let identity = DiskIdentity {
            vendor: "wicketd-integration-test".to_string(),
            model: "fake-disk".to_string(),
            serial: zpool.to_string(),
        };
        InternalDiskDetails::fake_details(
            identity,
            zpool,
            is_boot_disk,
            None,
            None,
        )
    };
    let mount_config = MountConfig {
        root: root.to_path_buf(),
        synthetic_disk_root: root.to_path_buf(),
    };
    InternalDisksReceiver::fake_static(
        Arc::new(mount_config),
        std::iter::once(fake_from_zpool(boot_zpool, true)).chain(
            other_zpools
                .iter()
                .copied()
                .map(|pool| fake_from_zpool(pool, false)),
        ),
    )
    .current_with_boot_disk()
}
