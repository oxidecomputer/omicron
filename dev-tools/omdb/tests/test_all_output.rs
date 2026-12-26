// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Smoke tests for the `omdb` tool
//!
//! Feel free to change the tool's output.  This test just makes it easy to make
//! sure you're only breaking what you intend.

use dropshot::Method;
use gateway_client::ClientInfo as _;
use http::StatusCode;
use nexus_db_model::DnsGroup;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_db_queries::db::datastore::DnsVersionUpdateBuilder;
use nexus_db_queries::db::datastore::fm::InsertSitrepError;
use nexus_test_utils::background::activate_background_task;
use nexus_test_utils::background::run_blueprint_rendezvous;
use nexus_test_utils::wait_for_producer;
use nexus_test_utils::{OXIMETER_UUID, PRODUCER_UUID};
use nexus_test_utils_macros::nexus_test;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::SledFilter;
use nexus_types::deployment::UnstableReconfiguratorState;
use nexus_types::fm;
use omicron_generation_kinds::ProblemRevNum;
use omicron_generation_kinds::SitrepAlertGeneration;
use omicron_generation_kinds::SitrepProblemGeneration;
use omicron_generation_kinds::SitrepSupportBundleGeneration;
use omicron_test_utils::dev::test_cmds::EXIT_FAILURE;
use omicron_test_utils::dev::test_cmds::OutputSnapshot;
use omicron_test_utils::dev::test_cmds::Redactor;
use omicron_test_utils::dev::test_cmds::assert_exit_code;
use omicron_test_utils::dev::test_cmds::path_to_executable;
use omicron_test_utils::dev::test_cmds::run_command;
use omicron_uuid_kinds::SitrepUuid;
use omicron_uuid_kinds::TypedUuid;
use omicron_uuid_kinds::TypedUuidKind;
use sled_agent_types::early_networking::SwitchSlot;
use slog_error_chain::InlineErrorChain;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use subprocess::Exec;
use uuid::Uuid;

/// name of the "omdb" executable
const CMD_OMDB: &str = env!("CARGO_BIN_EXE_omdb");

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

/// The `oximeter` list-producers command output is not easy to compare as a
/// string directly because the timing of registrations with both our test
/// producer and the one nexus registers. But, let's find our test producer
/// in the list.
fn assert_oximeter_list_producers_output(
    output: &str,
    ox_url: &str,
    test_producer: IpAddr,
) {
    assert!(
        output.contains(format!("Collector ID: {}", OXIMETER_UUID).as_str())
    );
    assert!(output.contains(ox_url));

    let found = output.lines().any(|line| {
        line.contains(PRODUCER_UUID)
            && line.contains(&test_producer.to_string())
    });

    assert!(
        found,
        "test producer {} and producer UUID {} not found on line together",
        test_producer, PRODUCER_UUID
    );
}

#[tokio::test]
async fn test_omdb_usage_errors() {
    clear_omdb_env();
    let cmd_path = path_to_executable(CMD_OMDB);
    let mut output = OutputSnapshot::new();
    let invocations: &[&[&'static str]] = &[
        // No arguments
        &[],
        // Help output
        &["--help"],
        // Bogus command
        &["not-a-command"],
        // Bogus argument
        &["--not-a-command"],
        // Command help output
        &["db"],
        &["db", "--help"],
        &["db", "alert"],
        &["db", "alert", "list", "--help"],
        // Nonexistent alert class
        &["db", "alert", "list", "--classes", "test.foo.bar", "test.foo.box"],
        &["db", "alert", "webhook", "delivery", "list", "--help"],
        // Nonexistent webhook delivery state and trigger
        &["db", "alert", "webhook", "delivery", "list", "--state", "bogus"],
        &["db", "alert", "webhook", "delivery", "list", "--trigger", "bogus"],
        &["db", "disks"],
        &["db", "dns"],
        &["db", "dns", "diff"],
        &["db", "dns", "names"],
        &["db", "inventory", "--help"],
        &["db", "inventory", "collections", "--help"],
        &["db", "inventory", "collections", "show"],
        &["db", "inventory", "collections", "show", "--help"],
        &["db", "inventory", "collections", "show", "all", "--help"],
        &["db", "inventory", "collections", "show", "sp", "--help"],
        &["db", "ereport"],
        &["db", "ereport", "list", "--help"],
        &["db", "ereport", "reporters", "--help"],
        &["db", "ereport", "info", "--help"],
        &["db", "sleds", "--help"],
        &["db", "sitrep", "--help"],
        &["db", "sitrep", "show", "--help"],
        &["db", "sitrep", "analysis-report", "--help"],
        // Invalid sitrep selectors: not a UUID, a version number, or "current"
        &["db", "sitrep", "show", "not-a-sitrep"],
        // Invalid sitrep selector: begins with 'v' but is not an integer.
        &["db", "sitrep", "show", "v1.2.3"],
        &["db", "saga"],
        &["db", "snapshots"],
        &["db", "network"],
        &["mgs"],
        &["nexus"],
        &["nexus", "background-tasks"],
        &["nexus", "background-tasks", "show", "--help"],
        &["nexus", "blueprints"],
        &["nexus", "sagas"],
        // Missing "--destructive" flag.  The URL is bogus but just ensures that
        // we get far enough to hit the error we care about.
        &[
            "nexus",
            "--nexus-internal-url",
            "http://[::1]:111",
            "sagas",
            "demo-create",
        ],
        &["nexus", "sleds"],
        &["sled-agent"],
        &["sled-agent", "zones"],
        &["sled-agent", "network-config"],
        &["oximeter", "--help"],
        &["oxql", "--help"],
        // Mispelled argument
        &["oxql", "--summarizes"],
        &["reconfigurator"],
        &["reconfigurator", "export"],
        &["reconfigurator", "archive"],
        // FM config help text. Mostly, let's check that the help text for the
        // settings look reasonable.
        &["nexus", "fm-config"],
        &["nexus", "fm-config", "show", "--help"],
        &["nexus", "fm-config", "set", "--help"],
    ];

    for args in invocations {
        do_run(&mut output, |exec| exec, &cmd_path, args).await;
    }

    output.assert_contents("tests/usage_errors.out");
}

#[tokio::test]
async fn test_omdb_success_cases() {
    // Use a custom ControlPlaneBuilder so we can enable background tasks
    // which might otherwise be disabled.
    // We want it enabled here so the omdb is realistic.
    let cptestctx =
        nexus_test_utils::ControlPlaneBuilder::new("test_omdb_success_cases")
            .with_extra_sled_agents(1)
            .customize_nexus_config(&|config| {
                config.pkg.background_tasks.sp_ereport_ingester.disable = false;
                // `fm_sitrep_gc` would delete the example sitrep inserted
                // below.
                config.pkg.background_tasks.fm.sitrep_gc_disable = true;
            })
            .start::<omicron_nexus::Server>()
            .await;
    clear_omdb_env();

    let cmd_path = path_to_executable(CMD_OMDB);

    let postgres_url = cptestctx.database.listen_url().to_string();
    let nexus_lockstep_url =
        format!("http://{}/", cptestctx.lockstep_client.bind_address);
    let mgs_url = cptestctx
        .gateway
        .get(&SwitchSlot::Switch0)
        .expect("nexus_test always sets up MGS on switch 0")
        .client
        .baseurl();
    let ox_url = format!("http://{}/", cptestctx.oximeter.server_address());
    let ox_test_producer = cptestctx.producer.address().ip();
    let ch_url = format!("http://{}/", cptestctx.clickhouse.http_address());

    let tmpdir = camino_tempfile::tempdir()
        .expect("failed to create temporary directory");
    let tmppath = tmpdir.path().join("reconfigurator-export.out");
    let initial_blueprint_id = cptestctx.initial_blueprint_id.to_string();

    // Get the CockroachDB metadata from the blueprint so we can redact it
    let initial_blueprint: Blueprint = dropshot::test_util::read_json(
        &mut cptestctx
            .lockstep_client
            .make_request_no_body(
                Method::GET,
                &format!("/deployment/blueprints/all/{initial_blueprint_id}"),
                StatusCode::OK,
            )
            .await
            .unwrap(),
    )
    .await;

    // Wait for Nexus to have gathered at least one inventory collection. (We'll
    // check below that `reconfigurator export` contains at least one, so have
    // to wait until there's one to export.)
    cptestctx
        .wait_for_at_least_one_inventory_collection(Duration::from_secs(60))
        .await;

    // Drive the FM task pipeline to its steady state, so that the omdb
    // snapshot of each task's last completed activation is deterministic
    // rather than racing the tasks' watch-channel triggers:
    //
    // 1. `fm_config_loader` loads the default config for the FM system.
    // 2. `fm_analysis` commits the first sitrep (unless its natural cadence
    //    already has). This run reports "committed new sitrep".
    // 3. `fm_sitrep_loader` loads that sitrep and publishes it on the sitrep
    //    watch channel.
    // 4. `fm_sitrep_history_pruner` runs with the loaded config and exactly
    //    one sitrep in the history, so its status deterministically reports
    //    the config it used and a count of 1, rather than "waiting for
    //    config". If we didn't run it explicitly after the config was loaded,
    //    its initial activation may race with the config loader and sometimes
    //    display that it's waiting for config, and sometimes display that it
    //    did nothing.
    // 5. `fm_analysis` re-runs with the loaded sitrep as its parent and
    //    reports "no changes" -- the steady-state output asserted below.
    //    (No later activation ever commits another sitrep here: this
    //    environment has no in-service control plane disks and no
    //    consumable ereports, so every post-load analysis is a no-op.)
    // 6. `fm_rendezvous` runs against the loaded sitrep, so its status shows
    //    the executed operations rather than "no FM situation report loaded".
    // 7. `fm_sitrep_history_pruner` runs, determines we have not reached the
    //    sitrep history limit, and does nothing. However, this task's status
    //    will print the count of sitrep history entries currently in the
    //    database, so activating it explicitly *after* analysis has committed
    //    the first sitrep ensures that its most recent status always says
    //    there's 1 sitrep, rather than depending on whether it ran before or
    //    after the analysis task.
    let lockstep_client = &cptestctx.lockstep_client;
    activate_background_task(lockstep_client, "fm_config_loader").await;
    activate_background_task(lockstep_client, "fm_analysis").await;
    activate_background_task(lockstep_client, "fm_sitrep_loader").await;
    activate_background_task(lockstep_client, "fm_sitrep_history_pruner").await;
    activate_background_task(lockstep_client, "fm_analysis").await;
    activate_background_task(lockstep_client, "fm_rendezvous").await;
    activate_background_task(lockstep_client, "fm_sitrep_history_pruner").await;

    // Make sure the planner loaded its config and ran at least once to ensure a
    // consistent status output.
    activate_background_task(lockstep_client, "reconfigurator_config_watcher")
        .await;
    activate_background_task(lockstep_client, "blueprint_planner").await;

    // Populate the `rendezvous_sled_bp_availability` table deterministically so
    // the BP AVAIL column in `omdb db sleds` has data present in it. Run
    // this twice: the first pass populates the table (unless a watch-triggered
    // activation already did), and the second reaches the steady state
    // asserted by the expectorate output.
    run_blueprint_rendezvous(&cptestctx.lockstep_client).await;
    run_blueprint_rendezvous(&cptestctx.lockstep_client).await;

    // Update DNS to remove some names so that we can later verify the
    // removed-names limit.
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx =
        OpContext::for_tests(cptestctx.logctx.log.clone(), datastore.clone());
    let mut update = DnsVersionUpdateBuilder::new(
        DnsGroup::External,
        "test removed-names fetch limit".to_string(),
        "test_omdb_success_cases".to_string(),
    );
    update.remove_name("@".to_string()).unwrap();
    update.remove_name("ns1".to_string()).unwrap();
    datastore
        .dns_update_from_version(
            &opctx,
            update,
            nexus_db_model::Generation::try_from(2).unwrap(),
        )
        .await
        .unwrap();

    let mut output = OutputSnapshot::new();

    let invocations: &[&[&str]] = &[
        &["db", "db-metadata", "ls-nexus"],
        // We expect this operation to fail (the nexus generation is the same
        // as the one in the target blueprint - it shouldn't be trying to
        // quiesce yet).
        //
        // We test a version of this command which sets this record to quiesced
        // anyway as the final invocation.
        &[
            "--destructive",
            "db",
            "db-metadata",
            "force-mark-nexus-quiesced",
            "--skip-confirmation",
            &cptestctx.server.server_context().nexus.id().to_string(),
        ],
        &["db", "disks", "list"],
        &["db", "dns", "show"],
        &["db", "dns", "diff", "external", "2"],
        &["db", "dns", "diff", "external", "2", "--fetch-limit", "2"],
        &["db", "dns", "diff", "external", "3", "--fetch-limit", "2"],
        &["db", "dns", "diff", "external", "3", "--fetch-limit", "3"],
        &["db", "dns", "names", "external", "2"],
        &["db", "instances"],
        &["db", "sleds"],
        &["db", "sleds", "-F", "discretionary"],
        &["db", "sitrep", "show", "current"],
        &["db", "sitrep", "show", "current", "--all-cases"],
        &["db", "sled-expunge-requests", "list"],
        &["mgs", "inventory"],
        &["nexus", "background-tasks", "doc"],
        // Hide "currently executing" to avoid a test flake in case a task is
        // running while this command is run. But note that there are other
        // output lines (particularly "last completed activation") which can
        // potentially be flaky. We haven't seen "last completed activation"
        // actually being flaky yet, though.
        &["nexus", "background-tasks", "show", "--no-executing-info"],
        // background tasks: test picking out specific names
        &[
            "nexus",
            "background-tasks",
            "show",
            "saga_recovery",
            "--no-executing-info",
        ],
        &[
            "nexus",
            "background-tasks",
            "show",
            "blueprint_loader",
            "blueprint_executor",
            "--no-executing-info",
        ],
        // background tasks: test recognized group names
        &[
            "nexus",
            "background-tasks",
            "show",
            "dns_internal",
            "--no-executing-info",
        ],
        &[
            "nexus",
            "background-tasks",
            "show",
            "dns_external",
            "--no-executing-info",
        ],
        &["nexus", "background-tasks", "show", "all", "--no-executing-info"],
        &["nexus", "sagas", "list"],
        &["--destructive", "nexus", "sagas", "demo-create"],
        &["nexus", "sagas", "list"],
        &[
            "--destructive",
            "nexus",
            "background-tasks",
            "activate",
            "inventory_collection",
        ],
        &["nexus", "blueprints", "list"],
        &["nexus", "blueprints", "show", &initial_blueprint_id],
        &["nexus", "blueprints", "show", "current-target"],
        &[
            "nexus",
            "blueprints",
            "diff",
            &initial_blueprint_id,
            "current-target",
        ],
        // This one should fail because it has no parent.
        &["nexus", "blueprints", "diff", &initial_blueprint_id],
        // reconfigurator config: show and set
        &["nexus", "reconfigurator-config", "show", "current"],
        // An explicit version that does not exist is an error, unlike something
        // like "current" on a rack that has never had a config.
        &["nexus", "reconfigurator-config", "show", "4294967295"],
        &["nexus", "update-status"],
        &["nexus", "update-status", "--details"],
        // NOTE: Enabling the planner here _may_ cause Nexus to start creating
        // new blueprints; any commands whose output is only stable if the set
        // of blueprints is stable must come before this command to avoid being
        // racy.
        &[
            "-w",
            "nexus",
            "reconfigurator-config",
            "set",
            "--planner-enabled",
            "true",
        ],
        &[
            "-w",
            "nexus",
            "reconfigurator-config",
            "set",
            "--disruption-policy",
            "migrate-or-terminate",
        ],
        &[
            "-w",
            "nexus",
            "reconfigurator-config",
            "set",
            "--sled-update-reboot-policy",
            "immediate-no-evacuation",
        ],
        &["nexus", "reconfigurator-config", "show", "current"],
        &["reconfigurator", "export", tmppath.as_str()],
        // We can't easily test the sled agent output because that's only
        // provided by a real sled agent, which is not available in the
        // ControlPlaneTestContext.

        // Test the whatis command with two known UUIDs
        &[
            "db",
            "whatis",
            "001de000-5110-4000-8000-000000000000",
            "001de000-05e4-4000-8000-000000004007",
        ],
        // The alert list command should accept multiple case IDs and multiple
        // alert classes. Note that this command shouldn't actually print any
        // alerts, which is fine; this is a test for the argument parsing.
        &[
            "db",
            "alert",
            "list",
            "--cases",
            "001de000-05e4-4000-8000-000000004007",
            "98b11fa2-3437-4704-83f5-e4aa5163e672",
        ],
        &["db", "alert", "list", "--classes", "test.foo.bar", "test.foo.baz"],
        // This operation will set the "db_metadata_nexus" state to quiesced.
        //
        // This would normally only be set by a Nexus as it shuts itself down;
        // save it for last to avoid causing a weird state while testing other
        // commands.
        &[
            "--destructive",
            "db",
            "db-metadata",
            "force-mark-nexus-quiesced",
            "--skip-confirmation",
            "--skip-blueprint-validation",
            &cptestctx.server.server_context().nexus.id().to_string(),
        ],
        // FM config: show and set
        &["nexus", "fm-config", "show", "current"],
        &[
            "-w",
            "nexus",
            "fm-config",
            "set",
            "--sitrep-limit",
            "3000",
            "--comment",
            "I am altering the config. Pray I do not alter it further.",
        ],
        &["nexus", "fm-config", "current"],
        &[
            "-w",
            "nexus",
            "fm-config",
            "set",
            "--analysis-enabled",
            "false",
            "--comment",
            "oops i altered it further",
        ],
        &["nexus", "fm-config", "current"],
        &["nexus", "fm-config", "show", "v1"],
    ];

    let mut redactor = Redactor::default();
    redactor
        .extra_variable_length("tmp_path", tmppath.as_str())
        .extra_fixed_length("blueprint_id", &initial_blueprint_id)
        .extra_variable_length(
            "cockroachdb_fingerprint",
            &initial_blueprint.cockroachdb_fingerprint,
        )
        // Error numbers vary between operating systems.
        .field("os error", r"\d+");

    let crdb_version =
        initial_blueprint.cockroachdb_setting_preserve_downgrade.to_string();
    if initial_blueprint.cockroachdb_setting_preserve_downgrade.is_set() {
        redactor.extra_variable_length("cockroachdb_version", &crdb_version);
    }

    // The `reconfigurator_config_watcher` task's output depends on
    // whether it has had time to complete an activation.
    redactor.field("config updated:", r"\w+");

    // The `tuf_artifact_replication` task's output depends on how
    // many sleds happened to register with Nexus before its first
    // execution. These redactions work around the issue described in
    // https://github.com/oxidecomputer/omicron/issues/7417.
    redactor
        .field("put config ok:", r"\d+")
        .field("list ok:", r"\d+")
        .field("triggered by", r"[\w ]+")
        .section(&["task: \"tuf_artifact_replication\"", "request ringbuf:"]);

    // The `capacity_metrics` task's sled and zpool sample counts depend on how
    // many sleds happened to register with Nexus before its first activation.
    redactor.field("sled samples:", r"\d+");
    redactor.field("zpool samples:", r"\d+");
    redactor.field("ip pool samples:", r"\d+");
    redactor.field("subnet pool samples:", r"\d+");

    // The `fm_analysis` task's input report includes a line comparing the
    // current inventory collection against the parent sitrep's collection,
    // which can be either "same" or "different" depending on whether a new
    // inventory was collected between sitreps. Collapse both forms.
    redactor.variable_regex(
        "fm_input_inv_comparison",
        r" --> (same collection as parent sitrep|different from parent sitrep \(collection [-a-f0-9]+\))",
    );

    // The `sp_ereport_ingester` task's output depends on how many simulated
    // sled agents ahppen to register with Nexus before its first execution.
    // These redactions work around the issue described in
    // https://github.com/oxidecomputer/omicron/issues/8979
    redactor
        .field("total ereports received:", r"\d+")
        .field("new ereports ingested:", r"\d+")
        .field("total HTTP requests sent:", r"\d+")
        .field("total collection errors:", r"\d+")
        .field("total reporters:", r"\d+")
        .field("contacted successfully:", r"\d+")
        .field("with ereports:", r"\d+")
        .field("without ereports:", r"\d+")
        .field("with collection errors:", r"\d+")
        .totally_annihilate_section(&[
            "task: \"sp_ereport_ingester\"",
            "errors listing reporters:",
        ])
        .totally_annihilate_section(&[
            "task: \"sp_ereport_ingester\"",
            "service processors:",
        ]);

    for args in invocations {
        println!("running commands with args: {:?}", args);
        let p = postgres_url.clone();
        let u = nexus_lockstep_url.clone();
        let g = mgs_url.to_owned();
        let ox = ox_url.clone();
        let ch = ch_url.clone();
        do_run_extra(
            &mut output,
            move |exec| {
                exec.env("OMDB_DB_URL", &p)
                    .env("OMDB_NEXUS_URL", &u)
                    .env("OMDB_MGS_URL", &g)
                    .env("OMDB_OXIMETER_URL", &ox)
                    .env("OMDB_CLICKHOUSE_URL", &ch)
            },
            &cmd_path,
            args,
            &redactor,
        )
        .await;
    }

    // The sitrep that Nexus produced has no cases or problems, so also show
    // one that does. Its IDs are all fixed, so they are not redacted.
    let example_sitrep_id =
        insert_example_sitrep(&opctx, datastore).await.to_string();
    let mut example_redactor = Redactor::default();
    example_redactor.uuids(false);
    // The open physical disk case in `insert_example_sitrep`.
    let example_case_id = Uuid::from_u128(10).to_string();
    let sitrep_show_args: &[&[&str]] = &[
        &["db", "sitrep", "show", &example_sitrep_id],
        &["db", "sitrep", "show", &example_sitrep_id, "--all-cases"],
        &[
            "db",
            "sitrep",
            "show",
            &example_sitrep_id,
            "--case",
            &example_case_id,
        ],
    ];

    for args in sitrep_show_args {
        let p = postgres_url.clone();
        do_run_extra(
            &mut output,
            move |exec| exec.env("OMDB_DB_URL", &p),
            &cmd_path,
            args,
            &example_redactor,
        )
        .await;
    }

    output.assert_contents("tests/successes.out");

    // The `reconfigurator-save` output is not easy to compare as a string.  But
    // let's make sure we can at least parse it and that it looks broadly like
    // what we'd expect.
    let generated = std::fs::read_to_string(&tmppath).unwrap_or_else(|error| {
        panic!(
            "failed to read temporary file containing reconfigurator-save \
            output: {:?}: {}",
            tmppath,
            InlineErrorChain::new(&error),
        )
    });
    let parsed: UnstableReconfiguratorState = serde_json::from_str(&generated)
        .unwrap_or_else(|error| {
            panic!(
                "failed to parse reconfigurator-save output (path {}): {}",
                tmppath,
                InlineErrorChain::new(&error),
            )
        });
    // Did we find at least one sled in the planning input, and at least one
    // collection?
    assert!(
        parsed
            .planning_input
            .all_sled_ids(SledFilter::Commissioned)
            .next()
            .is_some()
    );
    assert!(!parsed.collections.is_empty());

    // Exercise `omdb support-bundle collect` end-to-end. We don't add this
    // to the `successes.out` snapshot because the output includes a
    // randomly-generated bundle UUID, timing-dependent step durations,
    // and per-sled step names that would all need redaction. Instead we
    // run the command and verify the resulting zip is well-formed and
    // contains the expected metadata files.
    let bundle_path = tmpdir.path().join("bundle.zip");
    let bundle_args: &[&str] = &[
        "-w",
        "support-bundle",
        "collect",
        "--output",
        bundle_path.as_str(),
        "--tempdir",
        tmpdir.path().as_str(),
        "--reason",
        "integration test",
    ];
    let mut bundle_output = OutputSnapshot::new();
    let p = postgres_url.clone();
    let dns = cptestctx
        .internal_dns
        .dns_server
        .sole_local_address()
        .expect("exactly one internal DNS address")
        .to_string();
    do_run_no_redactions(
        &mut bundle_output,
        move |exec| exec.env("OMDB_DB_URL", &p).env("OMDB_DNS_SERVER", &dns),
        &cmd_path,
        bundle_args,
    )
    .await;
    let zip_file = std::fs::File::open(&bundle_path).unwrap_or_else(|err| {
        panic!(
            "bundle zip not produced at {bundle_path}: {}\n\
             omdb output was:\n{}",
            InlineErrorChain::new(&err),
            bundle_output.as_str(),
        )
    });
    let mut archive =
        zip::ZipArchive::new(zip_file).expect("bundle is a valid zip archive");
    for required in [
        "bundle_id.txt",
        "meta/reason_for_creation.txt",
        "meta/trace.json",
        "sp_task_dumps/sled_0/dump-0.zip",
        "sp_task_dumps/sled_1/dump-0.zip",
        "sp_task_dumps/switch_0/dump-0.zip",
        "sp_task_dumps/switch_1/dump-0.zip",
        "sp_components/sled_0.json",
        "sp_components/sled_1.json",
        "sp_components/switch_0.json",
        "sp_components/switch_1.json",
    ] {
        assert!(
            archive.by_name(required).is_ok(),
            "bundle zip is missing expected entry {required}",
        );
    }

    // The simulated sled SP reports details for its components without
    // error.
    let sp_components: Vec<serde_json::Value> = serde_json::from_reader(
        archive
            .by_name("sp_components/sled_0.json")
            .expect("bundle zip contains sled 0 SP components"),
    )
    .expect("SP components file is valid JSON");
    assert!(
        sp_components.iter().all(|c| c.get("error").is_none()),
        "SP components should have no errors: {sp_components:#?}",
    );
    assert!(
        sp_components.iter().any(|c| c["details"]
            .as_array()
            .is_some_and(|details| !details.is_empty())),
        "SP components should include details: {sp_components:#?}",
    );

    // Now exercise the stdout-streaming path: omit `--output` and
    // capture stdout as bytes. Verifies the data-descriptor zip variant
    // produced by `bundle_to_stream` is well-formed and contains the
    // expected metadata.
    let stdout_path = tmpdir.path().join("bundle-stdout.zip");
    let stdout_file =
        std::fs::File::create(&stdout_path).expect("create stdout capture");
    let cmd_path_owned = cmd_path.to_path_buf();
    let p = postgres_url.clone();
    let dns = cptestctx
        .internal_dns
        .dns_server
        .sole_local_address()
        .expect("exactly one internal DNS address")
        .to_string();
    let stream_tempdir = tmpdir.path().to_owned();
    let exit_status = tokio::task::spawn_blocking(move || {
        Exec::cmd(&cmd_path_owned)
            .env("OMDB_DB_URL", &p)
            .env("OMDB_DNS_SERVER", &dns)
            .env("RUST_BACKTRACE", "1")
            .env("RUST_LIB_BACKTRACE", "0")
            .args(&[
                "-w",
                "support-bundle",
                "collect",
                "--tempdir",
                stream_tempdir.as_str(),
                "--reason",
                "integration test (stdout)",
            ])
            .stdout(subprocess::Redirection::File(stdout_file))
            .join()
            .expect("running omdb to stream a bundle")
    })
    .await
    .expect("spawn_blocking");
    assert!(exit_status.success(), "stdout streaming failed: {exit_status:?}");
    let zip_file = std::fs::File::open(&stdout_path)
        .expect("captured stdout file should exist");
    let mut archive = zip::ZipArchive::new(zip_file)
        .expect("streamed bundle is a valid zip archive");
    for required in [
        "bundle_id.txt",
        "meta/reason_for_creation.txt",
        "meta/trace.json",
        "sp_task_dumps/sled_0/dump-0.zip",
        "sp_task_dumps/sled_1/dump-0.zip",
        "sp_task_dumps/switch_0/dump-0.zip",
        "sp_task_dumps/switch_1/dump-0.zip",
        "sp_components/sled_0.json",
        "sp_components/sled_1.json",
        "sp_components/switch_0.json",
        "sp_components/switch_1.json",
    ] {
        assert!(
            archive.by_name(required).is_ok(),
            "streamed bundle zip is missing expected entry {required}",
        );
    }

    let ox_invocation = &["oximeter", "list-producers"];
    let mut ox_output = OutputSnapshot::new();
    let ox = ox_url.clone();

    wait_for_producer(
        &cptestctx.oximeter,
        PRODUCER_UUID.parse::<Uuid>().unwrap(),
    )
    .await;
    do_run_no_redactions(
        &mut ox_output,
        move |exec| exec.env("OMDB_OXIMETER_URL", &ox),
        &cmd_path,
        ox_invocation,
    )
    .await;
    assert_oximeter_list_producers_output(
        ox_output.as_str(),
        &ox_url,
        ox_test_producer,
    );

    cptestctx.teardown().await;
}

/// Verify that we properly deal with cases where:
///
/// - a URL is specified on the command line
/// - a URL is specified in both places
///
/// for both of the URLs that we accept.  We don't need to check the cases where
/// (1) no URL is specified in either place because that's covered by the usage
/// test above, nor (2) the URL is specified only in the environment because
/// that's covered by the success tests above.
#[nexus_test(extra_sled_agents = 1)]
async fn test_omdb_env_settings(cptestctx: &ControlPlaneTestContext) {
    clear_omdb_env();

    let cmd_path = path_to_executable(CMD_OMDB);
    let postgres_url = cptestctx.database.listen_url().to_string();
    let nexus_lockstep_url =
        format!("http://{}", cptestctx.lockstep_client.bind_address);
    let ox_url = format!("http://{}/", cptestctx.oximeter.server_address());
    let ox_test_producer = cptestctx.producer.address().ip();
    let ch_url = format!("http://{}/", cptestctx.clickhouse.http_address());
    let dns_sockaddr = cptestctx
        .internal_dns
        .dns_server
        .sole_local_address()
        .expect("exactly one internal DNS address");
    let mut output = OutputSnapshot::new();

    // The blueprint_rendezvous task needs an inventory collection to run.
    cptestctx
        .wait_for_at_least_one_inventory_collection(Duration::from_secs(60))
        .await;

    // Populate the `rendezvous_sled_bp_availability` table deterministically so
    // the BP AVAIL column in `omdb db sleds` has data present in it.
    run_blueprint_rendezvous(&cptestctx.lockstep_client).await;

    // Database URL
    // Case 1: specified on the command line
    let args = &["db", "--db-url", &postgres_url, "sleds"];
    do_run(&mut output, |exec| exec, &cmd_path, args).await;

    // Case 2: specified in multiple places (command-line argument wins)
    let args = &["db", "--db-url", "junk", "sleds"];
    let p = postgres_url.clone();
    do_run(
        &mut output,
        move |exec| exec.env("OMDB_DB_URL", &p),
        &cmd_path,
        args,
    )
    .await;

    // Nexus URL
    // Case 1: specified on the command line
    let args = &[
        "nexus",
        "--nexus-internal-url",
        &nexus_lockstep_url.clone(),
        "background-tasks",
        "doc",
    ];
    do_run(&mut output, |exec| exec, &cmd_path.clone(), args).await;

    // Case 2: specified in multiple places (command-line argument wins)
    let args =
        &["nexus", "--nexus-internal-url", "junk", "background-tasks", "doc"];
    let n = nexus_lockstep_url.clone();
    do_run(
        &mut output,
        move |exec| exec.env("OMDB_NEXUS_URL", &n),
        &cmd_path,
        args,
    )
    .await;

    // Verify that if you provide a working internal DNS server, you can omit
    // the URLs.  That's true regardless of whether you pass it on the command
    // line or via an environment variable.
    let args = &["nexus", "background-tasks", "doc"];
    do_run(
        &mut output,
        move |exec| exec.env("OMDB_DNS_SERVER", dns_sockaddr.to_string()),
        &cmd_path,
        args,
    )
    .await;

    let args = &[
        "--dns-server",
        &dns_sockaddr.to_string(),
        "nexus",
        "background-tasks",
        "doc",
    ];
    do_run(&mut output, move |exec| exec, &cmd_path, args).await;

    let args = &["db", "sleds"];
    do_run(
        &mut output,
        move |exec| exec.env("OMDB_DNS_SERVER", dns_sockaddr.to_string()),
        &cmd_path,
        args,
    )
    .await;

    let args = &["--dns-server", &dns_sockaddr.to_string(), "db", "sleds"];
    do_run(&mut output, move |exec| exec, &cmd_path, args).await;

    // That said, the "sagas" command prints an extra warning in this case.
    let args = &["nexus", "sagas", "list"];
    do_run(
        &mut output,
        move |exec| exec.env("OMDB_DNS_SERVER", &dns_sockaddr.to_string()),
        &cmd_path,
        args,
    )
    .await;

    // Case: specified in multiple places (command-line argument wins)
    let args = &["oximeter", "--oximeter-url", "junk", "list-producers"];
    let ox = ox_url.clone();
    do_run(
        &mut output,
        move |exec| exec.env("OMDB_OXIMETER_URL", &ox),
        &cmd_path,
        args,
    )
    .await;

    // Case: specified in multiple places (command-line argument wins)
    let args = &["oxql", "--clickhouse-url", "junk"];
    do_run(
        &mut output,
        move |exec| exec.env("OMDB_CLICKHOUSE_URL", &ch_url),
        &cmd_path,
        args,
    )
    .await;

    output.assert_contents("tests/env.out");

    // Oximeter URL
    // Case 1: specified on the command line.
    // Case 2: is covered by the success tests above.
    let ox_args1 = &["oximeter", "--oximeter-url", &ox_url, "list-producers"];
    let mut ox_output1 = OutputSnapshot::new();
    wait_for_producer(
        &cptestctx.oximeter,
        PRODUCER_UUID.parse::<Uuid>().unwrap(),
    )
    .await;
    do_run_no_redactions(
        &mut ox_output1,
        move |exec| exec,
        &cmd_path,
        ox_args1,
    )
    .await;
    assert_oximeter_list_producers_output(
        ox_output1.as_str(),
        &ox_url,
        ox_test_producer,
    );
}

/// Inserts a sitrep with example cases and problems, returning its ID.
///
/// The sitrep has no parent, so it loses to the sitrep that Nexus already
/// committed and is left out of the sitrep history.
async fn insert_example_sitrep(
    opctx: &OpContext,
    datastore: &DataStore,
) -> SitrepUuid {
    use nexus_types::fm::ereport::{Ena, EreportData, EreportId, Reporter};
    use nexus_types::fm::problem::ProblemCode::{
        SmfSvcsInMaintenance, UnhealthyZpool,
    };

    // Cases and their contents are displayed in ID order, so the IDs are
    // fixed to keep the output stable.
    fn id<T: TypedUuidKind>(n: u128) -> TypedUuid<T> {
        TypedUuid::from_u128(n)
    }

    let sitrep_id: SitrepUuid = id(1);
    let earlier_sitrep_id: SitrepUuid = id(2);
    let even_earlier_sitrep_id: SitrepUuid = id(6);
    let now = chrono::Utc::now();

    // Reading back a case's ereports requires that they exist in the
    // `ereport` table. No diagnosis engine consumes these classes.
    let restart_id = id(3);
    let collector_id = id(4);
    let rack_id = id(5);
    let reporter =
        Reporter::Sp { sp_type: nexus_types::inventory::SpType::Sled, slot: 7 };
    let ereport_data = |class: &str| EreportData {
        part_number: Some("913-0000019".to_string()),
        serial_number: Some("BRM42220007".to_string()),
        class: Some(class.to_string()),
        report: serde_json::json!({}),
    };
    let disk_ereport = (Ena(1), ereport_data("ereport.example.disk"));
    let zpool_ereport = (Ena(2), ereport_data("ereport.example.zpool"));
    let psu_ereport = (Ena(3), ereport_data("ereport.example.psu"));
    datastore
        .ereports_insert(
            opctx,
            restart_id,
            now,
            collector_id,
            rack_id,
            reporter,
            [disk_ereport.clone(), zpool_ereport.clone(), psu_ereport.clone()],
        )
        .await
        .expect("inserted ereports");
    let case_ereport = |n: u128, (ena, data): (Ena, EreportData)| {
        let ereport_id = EreportId { restart_id, ena };
        fm::case::CaseEreport {
            id: id(n),
            ereport: Arc::new(fm::Ereport::new(
                ereport_id,
                now,
                collector_id,
                data,
                reporter,
            )),
            assigned_sitrep_id: sitrep_id,
            comment: format!("ereport {ereport_id} looks relevant"),
        }
    };

    // An open case with everything a case can hold.
    let disk_case = fm::Case {
        id: id(10),
        metadata: fm::case::Metadata {
            created_sitrep_id: sitrep_id,
            closed_sitrep_id: None,
            de: fm::DiagnosisEngineKind::PhysicalDisk,
            comment: "zpool is degraded".to_string(),
        },
        ereports: [
            case_ereport(11, disk_ereport),
            case_ereport(12, zpool_ereport),
        ]
        .into_iter()
        .collect(),
        facts: [fm::case::Fact {
            metadata: fm::FactMetadata {
                id: id(13),
                created_sitrep_id: sitrep_id,
                comment: "zpool health was observed in inventory".to_string(),
            },
            payload: fm::DiskFact::ZpoolUnhealthy(
                fm::ZpoolUnhealthyFactPayload {
                    physical_disk_id: id(14),
                    zpool_id: id(15),
                    last_seen_health:
                        nexus_types::inventory::ZpoolHealth::Degraded,
                    observed_in_inv: id(16),
                    time_observed: now,
                },
            )
            .into(),
        }]
        .into_iter()
        .collect(),
        alerts_requested: [fm::case::AlertRequest {
            id: id(17),
            class: nexus_types::alert::AlertClass::TestFoo,
            version: 0,
            payload: serde_json::json!({}),
            requested_sitrep_id: sitrep_id,
            comment: "tell someone about the zpool".to_string(),
        }]
        .into_iter()
        .collect(),
        support_bundles_requested: [fm::case::SupportBundleRequest {
            id: id(18),
            requested_sitrep_id: sitrep_id,
            data_selection:
                nexus_types::support_bundle::BundleDataSelection::all(),
            comment: "collect everything".to_string(),
        }]
        .into_iter()
        .collect(),
        problems: [fm::case::CaseProblem {
            problem_id: id(100),
            linked_sitrep_id: sitrep_id,
            comment: "the degraded zpool is a problem".to_string(),
        }]
        .into_iter()
        .collect(),
    };

    // A case from an earlier sitrep. In this sitrep, an ereport was added and
    // the case was closed.
    let psu_case = fm::Case {
        id: id(20),
        metadata: fm::case::Metadata {
            created_sitrep_id: earlier_sitrep_id,
            closed_sitrep_id: Some(sitrep_id),
            de: fm::DiagnosisEngineKind::PowerShelf,
            comment: "PSU was reseated".to_string(),
        },
        ereports: [case_ereport(21, psu_ereport)].into_iter().collect(),
        facts: Default::default(),
        alerts_requested: Default::default(),
        support_bundles_requested: Default::default(),
        problems: Default::default(),
    };

    let empty_case = |n: u128,
                      de: fm::DiagnosisEngineKind,
                      created_sitrep_id: SitrepUuid,
                      closed_sitrep_id: Option<SitrepUuid>,
                      comment: &str| fm::Case {
        id: id(n),
        metadata: fm::case::Metadata {
            created_sitrep_id,
            closed_sitrep_id,
            de,
            comment: comment.to_string(),
        },
        ereports: Default::default(),
        facts: Default::default(),
        alerts_requested: Default::default(),
        support_bundles_requested: Default::default(),
        problems: Default::default(),
    };
    let unchanged_case = empty_case(
        40,
        fm::DiagnosisEngineKind::Saga,
        earlier_sitrep_id,
        None,
        "opened earlier, no changes in this sitrep",
    );
    let mut changed_case = empty_case(
        50,
        fm::DiagnosisEngineKind::Certificate,
        earlier_sitrep_id,
        None,
        "opened earlier,\nalert requested in this sitrep",
    );
    changed_case
        .alerts_requested
        .insert_unique(fm::case::AlertRequest {
            id: id(51),
            class: nexus_types::alert::AlertClass::TestFoo,
            version: 0,
            payload: serde_json::json!({}),
            requested_sitrep_id: sitrep_id,
            comment: "the certificate is still bad".to_string(),
        })
        .expect("alert request IDs are unique");
    let transient_case = empty_case(
        60,
        fm::DiagnosisEngineKind::SmfService,
        sitrep_id,
        Some(sitrep_id),
        "opened and closed in this sitrep",
    );
    let closed_here_case = empty_case(
        70,
        fm::DiagnosisEngineKind::PhysicalDisk,
        earlier_sitrep_id,
        Some(sitrep_id),
        "opened earlier, closed in this sitrep",
    );
    let closed_earlier_case = empty_case(
        80,
        fm::DiagnosisEngineKind::PowerShelf,
        even_earlier_sitrep_id,
        Some(earlier_sitrep_id),
        "closed in an earlier sitrep",
    );

    // Like the cases above, the problems below cover each combination of
    // markers in the problem summary's activity gutter.
    let revision = |number: u32,
                    requested_sitrep_id: SitrepUuid,
                    code: fm::problem::ProblemCode,
                    resolved: bool,
                    summary: &str| {
        fm::problem::SitrepRevision {
            number: ProblemRevNum::from_u32(number),
            requested_sitrep_id,
            state: if resolved {
                fm::problem::Resolution {
                    time_resolved: now,
                    message: "it's not a problem anymore".to_string(),
                }
                .into()
            } else {
                fm::problem::ProblemState::Active
            },
            code,
            summary: summary.to_string(),
            description: format!("description of revision {number}"),
            action_required: "none, it's not a real problem".to_string(),
        }
    };
    let problem =
        |n: u128,
         requested_sitrep_id: SitrepUuid,
         comment: &str,
         revisions: Vec<fm::problem::SitrepRevision>| {
            fm::problem::SitrepProblem {
                id: id(n),
                requested_sitrep_id,
                comment: comment.to_string(),
                revisions: revisions.into_iter().collect(),
                alerts: Default::default(),
                support_bundles: Default::default(),
            }
        };

    // The problem for the open disk case, created in this sitrep along with
    // links to that case's alert and support bundle.
    let mut zpool_problem = problem(
        100,
        sitrep_id,
        "zpool is degraded",
        vec![revision(
            1,
            sitrep_id,
            UnhealthyZpool,
            false,
            "Degraded ZFS pool on sled BRM42220007 disk N3",
        )],
    );
    zpool_problem
        .alerts
        .insert_unique(fm::problem::AlertLink {
            alert_id: id(17),
            revision: ProblemRevNum::from_u32(1),
            linked_sitrep_id: sitrep_id,
            comment: "initial alert for this problem".to_string(),
        })
        .expect("alert link IDs are unique");
    zpool_problem
        .support_bundles
        .insert_unique(fm::problem::SupportBundleLink {
            support_bundle_id: id(18),
            revision: ProblemRevNum::from_u32(1),
            linked_sitrep_id: sitrep_id,
            comment: "dumps from impacted sled".to_string(),
        })
        .expect("support bundle link IDs are unique");
    let unchanged_problem = problem(
        110,
        earlier_sitrep_id,
        "created earlier, no changes in this sitrep",
        vec![revision(
            1,
            earlier_sitrep_id,
            UnhealthyZpool,
            false,
            "Faulted ZFS pool on sled BRM42220012 disk N5",
        )],
    );
    let resolved_here_problem = problem(
        120,
        earlier_sitrep_id,
        "created earlier, resolved in this sitrep",
        vec![
            revision(
                1,
                earlier_sitrep_id,
                UnhealthyZpool,
                false,
                "Degraded ZFS pool on sled BRM42220002 disk N0",
            ),
            revision(
                2,
                sitrep_id,
                UnhealthyZpool,
                true,
                "Faulted disk N0 on sled BRM42220002 has been replaced",
            ),
        ],
    );
    // Resolved problems are carried forward until rendezvous has created
    // their externally visible records.
    let resolved_earlier_problem = problem(
        130,
        even_earlier_sitrep_id,
        "resolved in an earlier sitrep",
        vec![
            revision(
                1,
                even_earlier_sitrep_id,
                UnhealthyZpool,
                false,
                "Faulted ZFS pool on sled BRM42220023 disk N9",
            ),
            revision(
                2,
                earlier_sitrep_id,
                UnhealthyZpool,
                true,
                "Faulted disk N9 on sled BRM42220023 has been expunged.",
            ),
        ],
    );
    let revised_problem = problem(
        140,
        earlier_sitrep_id,
        "created earlier,\nrevised in this sitrep",
        vec![
            revision(
                1,
                earlier_sitrep_id,
                SmfSvcsInMaintenance,
                false,
                "1 control plane service on sled BRM42220014 in maintenance",
            ),
            revision(
                2,
                sitrep_id,
                SmfSvcsInMaintenance,
                false,
                "3 control plane services on sled BRM42220014 in maintenance",
            ),
        ],
    );
    let mut linked_problem = problem(
        150,
        earlier_sitrep_id,
        "created earlier, alert linked in this sitrep",
        vec![revision(
            1,
            earlier_sitrep_id,
            SmfSvcsInMaintenance,
            false,
            "NTP service on sled BRM42220008 in maintenance",
        )],
    );
    linked_problem
        .alerts
        .insert_unique(fm::problem::AlertLink {
            alert_id: id(151),
            revision: ProblemRevNum::from_u32(1),
            linked_sitrep_id: sitrep_id,
            comment: "the service is still in maintenance".to_string(),
        })
        .expect("alert link IDs are unique");
    let transient_problem = problem(
        160,
        sitrep_id,
        "created and resolved in this sitrep",
        vec![revision(
            1,
            sitrep_id,
            SmfSvcsInMaintenance,
            true,
            "Internal DNS service on sled BRM42220019 in maintenance",
        )],
    );
    let problems = fm::AllProblems::try_from_iter([
        zpool_problem,
        unchanged_problem,
        resolved_here_problem,
        resolved_earlier_problem,
        revised_problem,
        linked_problem,
        transient_problem,
    ])
    .expect("example problems are valid");

    let sitrep = fm::Sitrep {
        metadata: fm::SitrepMetadata {
            id: sitrep_id,
            parent_sitrep_id: None,
            // No such collection exists.
            inv_collection_id: id(30),
            next_inv_min_time_started: now,
            creator_id: collector_id,
            comment: "an example sitrep with cases and problems".to_string(),
            time_created: now,
            alert_generation: SitrepAlertGeneration::new(),
            support_bundle_generation: SitrepSupportBundleGeneration::new(),
            problem_generation: SitrepProblemGeneration::new(),
        },
        cases: [
            disk_case,
            psu_case,
            unchanged_case,
            changed_case,
            transient_case,
            closed_here_case,
            closed_earlier_case,
        ]
        .into_iter()
        .collect(),
        ereports_by_id: Default::default(),
        problems,
    };
    match datastore.fm_sitrep_insert(opctx, sitrep, None).await {
        Err(InsertSitrepError::ParentNotCurrent(_)) => {}
        Ok(()) => panic!("the example sitrep was made current"),
        Err(error) => panic!(
            "failed to insert the example sitrep: {}",
            InlineErrorChain::new(&error),
        ),
    }

    sitrep_id
}

async fn do_run<F>(
    output: &mut OutputSnapshot,
    modexec: F,
    cmd_path: &Path,
    args: &[&str],
) where
    F: FnOnce(Exec) -> Exec + Send + 'static,
{
    do_run_extra(output, modexec, cmd_path, args, &Redactor::default()).await;
}

async fn do_run_no_redactions<F>(
    output: &mut OutputSnapshot,
    modexec: F,
    cmd_path: &Path,
    args: &[&str],
) where
    F: FnOnce(Exec) -> Exec + Send + 'static,
{
    do_run_extra(output, modexec, cmd_path, args, &Redactor::noop()).await;
}

async fn do_run_extra<F>(
    output: &mut OutputSnapshot,
    modexec: F,
    cmd_path: &Path,
    args: &[&str],
    redactor: &Redactor<'_>,
) where
    F: FnOnce(Exec) -> Exec + Send + 'static,
{
    let command_line = format!(
        "EXECUTING COMMAND: {} {:?}",
        cmd_path.file_name().expect("missing command").to_string_lossy(),
        args.iter().map(|r| redactor.do_redact(r)).collect::<Vec<_>>()
    );

    // Using `subprocess`, the child process will be spawned synchronously.  In
    // some cases it then tries to make an HTTP request back into this process.
    // But if the executor is blocked on the child process, the HTTP server
    // acceptor won't run and we'll deadlock.  So we use spawn_blocking() to run
    // the child process from a different thread.  tokio requires that these be
    // 'static (it does not know that we're going to wait synchronously for the
    // task) so we need to create owned versions of these arguments.
    let cmd_path = cmd_path.to_owned();
    let owned_args: Vec<_> = args.into_iter().map(|s| s.to_string()).collect();
    let (exit_status, stdout_text, stderr_text) =
        tokio::task::spawn_blocking(move || {
            let exec = modexec(
                Exec::cmd(cmd_path)
                    // Set RUST_BACKTRACE explicitly for consistency between CI
                    // and developers' local runs.  We set it to 1 so that in
                    // the event of a panic, particularly in CI, we have more
                    // information about what went wrong.  But we set
                    // RUST_LIB_BACKTRACE=1 so that we don't get a dump to
                    // stderr for all the Errors that get created and handled
                    // gracefully.
                    .env("RUST_BACKTRACE", "1")
                    .env("RUST_LIB_BACKTRACE", "0")
                    .args(&owned_args),
            );
            run_command(exec)
        })
        .await
        .unwrap();

    output.push(
        format_args!("{command_line}\ntermination: {exit_status:?}"),
        redactor.do_redact(&stdout_text),
        redactor.do_redact(&stderr_text),
    );
}

#[test]
fn test_omdb_unreachable_nexus_exits_nonzero() {
    clear_omdb_env();
    let cmd_path = path_to_executable(CMD_OMDB);
    // Nothing can listen on port 1 (it is privileged and unassigned), so every
    // request to this URL is refused immediately.
    const UNREACHABLE_NEXUS: &str = "http://127.0.0.1:1/";

    let invocations: &[(&[&str], &str)] = &[
        (
            &["nexus", "clickhouse-policy", "get"],
            "Error: retrieving clickhouse policy",
        ),
        (
            &["nexus", "oximeter-read-policy", "get"],
            "Error: retrieving oximeter read policy",
        ),
        (
            &["nexus", "reconfigurator-config", "show", "current"],
            "Error: retrieving reconfigurator config",
        ),
    ];

    for &(invocation, expected_error) in invocations {
        let exec = Exec::cmd(&cmd_path)
            .args(invocation)
            .env("OMDB_NEXUS_URL", UNREACHABLE_NEXUS);
        let (exit_status, stdout_text, stderr_text) = run_command(exec);
        assert_exit_code(exit_status, EXIT_FAILURE, &stderr_text);
        assert_eq!(
            stdout_text, "",
            "{invocation:?} should print nothing on stdout"
        );
        assert!(
            stderr_text.lines().any(|line| line == expected_error),
            "{invocation:?}: missing {expected_error:?} in stderr:\n{stderr_text}"
        );
    }
}

// We're testing behavior that can be affected by OMDB-related environment
// variables.  Clear all of them from the current process so that all child
// processes don't have them.  OMDB environment variables can affect even the
// help output provided by clap.  See clap-rs/clap#5673 for an example.
fn clear_omdb_env() {
    // Rust documents that it's not safe to manipulate the environment in a
    // multi-threaded process outside of Windows because it's possible that
    // other threads are reading or writing the environment and most systems do
    // not support this.  On illumos, the underlying interfaces are broadly
    // thread-safe.  Further, Omicron only supports running tests under `cargo
    // nextest`, in which case there are no threads running concurrently here
    // that may be reading or modifying the environment.
    for (env_var, _) in std::env::vars().filter(|(k, _)| k.starts_with("OMDB_"))
    {
        eprintln!("removing {:?} from environment", env_var);
        // SAFETY: https://nexte.st/docs/configuration/env-vars/#altering-the-environment-within-tests
        unsafe { std::env::remove_var(env_var) };
    }
}
