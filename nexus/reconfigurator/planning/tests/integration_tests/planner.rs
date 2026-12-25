// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use assert_matches::assert_matches;
use camino::Utf8Path;
use camino::Utf8PathBuf;
use chrono::DateTime;
use chrono::Utc;
use clickhouse_admin_types::keeper::ClickhouseKeeperClusterMembership;
use clickhouse_admin_types::keeper::KeeperId;
use expectorate::assert_contents;
use iddqd::IdOrdMap;
use nexus_reconfigurator_planning::blueprint_editor::ExternalNetworkingAllocator;
use nexus_reconfigurator_planning::system::FAKE_ROT_RKTH;
use nexus_reconfigurator_simulation::BlueprintId;
use nexus_reconfigurator_simulation::CollectionId;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::BlueprintArtifactMeasurements;
use nexus_types::deployment::BlueprintArtifactVersion;
use nexus_types::deployment::BlueprintDatasetDisposition;
use nexus_types::deployment::BlueprintDiffSummary;
use nexus_types::deployment::BlueprintExpungedZoneAccessReason;
use nexus_types::deployment::BlueprintMeasurements;
use nexus_types::deployment::BlueprintPhysicalDiskDisposition;
use nexus_types::deployment::BlueprintSingleMeasurement;
use nexus_types::deployment::BlueprintSource;
use nexus_types::deployment::BlueprintZoneConfig;
use nexus_types::deployment::BlueprintZoneDisposition;
use nexus_types::deployment::BlueprintZoneImageSource;
use nexus_types::deployment::BlueprintZoneType;
use nexus_types::deployment::ClickhouseMode;
use nexus_types::deployment::ClickhousePolicy;
use nexus_types::deployment::CockroachDbClusterVersion;
use nexus_types::deployment::CockroachDbPreserveDowngrade;
use nexus_types::deployment::CockroachDbSettings;
use nexus_types::deployment::OmicronZoneExternalSnat;
use nexus_types::deployment::OmicronZoneExternalSnatIpv6;
use nexus_types::deployment::OperatorStatus;
use nexus_types::deployment::PendingMgsUpdateDetails;
use nexus_types::deployment::PendingMgsUpdates;
use nexus_types::deployment::PlannerConfig;
use nexus_types::deployment::QuiesceInfo;
use nexus_types::deployment::ReconfiguratorDisruptionPolicy;
use nexus_types::deployment::ReflectsCollection;
use nexus_types::deployment::SledDisk;
use nexus_types::deployment::SledUpdateRebootPolicy;
use nexus_types::deployment::TargetReleaseDescription;
use nexus_types::deployment::UpdateWait;
use nexus_types::deployment::ZoneRunningStatus;
use nexus_types::deployment::blueprint_zone_type;
use nexus_types::deployment::blueprint_zone_type::InternalDns;
use nexus_types::external_api::physical_disk::PhysicalDiskPolicy;
use nexus_types::external_api::physical_disk::PhysicalDiskState;
use nexus_types::external_api::sled::SledPolicy;
use nexus_types::external_api::sled::SledProvisionPolicy;
use nexus_types::external_api::sled::SledState;
use nexus_types::inventory::CockroachStatus;
use nexus_types::inventory::Collection;
use nexus_types::inventory::InternalDnsGenerationStatus;
use nexus_types::inventory::TimeSync;
use nexus_types::tuf_repo::TufRepoDescription;
use omicron_common::address::Ipv4Range;
use omicron_common::api::external::ByteCount;
use omicron_common::api::external::MacAddr;
use omicron_common::api::external::Vni;
use omicron_common::api::internal::shared::PrivateIpConfig;
use omicron_common::disk::DatasetKind;
use omicron_common::policy::BOUNDARY_NTP_REDUNDANCY;
use omicron_common::policy::COCKROACHDB_REDUNDANCY;
use omicron_common::policy::CRUCIBLE_PANTRY_REDUNDANCY;
use omicron_common::policy::INTERNAL_DNS_REDUNDANCY;
use omicron_common::policy::NEXUS_REDUNDANCY;
use omicron_deployment_graph::DEPLOYMENT_UNIT_DAG_PATH;
use omicron_deployment_graph::DagEdge;
use omicron_deployment_graph::DagEdgesFile;
use omicron_deployment_graph::DeploymentUnitName;
use omicron_deployment_graph::OMICRON_LS_APIS_PATH;
use omicron_generation_kinds::WicketSshAuthGeneration;
use omicron_generation_kinds::{NexusGeneration, SledConfigGeneration};
use omicron_test_utils::dev::test_setup_log;
use omicron_uuid_kinds::ExternalIpUuid;
use omicron_uuid_kinds::OmicronZoneUuid;
use omicron_uuid_kinds::PhysicalDiskUuid;
use omicron_uuid_kinds::SledUuid;
use omicron_uuid_kinds::ZpoolUuid;
use oxnet::Ipv6Net;
use reconfigurator_cli::test_utils::ReconfiguratorCliTestState;
use semver::Version;
use sled_agent_types::disk::DiskIdentity;
use sled_agent_types::disk::M2Slot;
use sled_agent_types::inventory::ConfigReconcilerInventory;
use sled_agent_types::inventory::ConfigReconcilerInventoryResult;
use sled_agent_types::inventory::NetworkInterface;
use sled_agent_types::inventory::NetworkInterfaceKind;
use sled_agent_types::inventory::OmicronZoneType;
use sled_agent_types::inventory::SourceNatConfigV6;
use sled_agent_types::inventory::WicketSshAuth;
use sled_agent_types::inventory::WicketSshAuthKind;
use sled_agent_types::inventory::ZoneKind;
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::env;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::sync::Arc;
use strum::IntoEnumIterator;
use tufaceous_artifact::Artifact;
use tufaceous_artifact::ArtifactHash;
use tufaceous_artifact::ArtifactSet;
use tufaceous_artifact::ArtifactVersion;
use tufaceous_artifact::KnownArtifactTags;
use tufaceous_artifact::OsBoard;
use tufaceous_artifact::OsPhase1Tags;
use tufaceous_artifact::OsPhase2Tags;
use tufaceous_artifact::OsVariant;
use tufaceous_artifact::RotBootloaderTags;
use tufaceous_artifact::RotKeyTableHash;
use tufaceous_artifact::RotSlot;
use tufaceous_artifact::RotTags;
use tufaceous_artifact::SpTags;
use tufaceous_artifact::ZoneTags;
use typed_rng::TypedUuidRng;
use uuid::Uuid;

#[track_caller]
fn assert_blueprint_diff_is_empty(bp1: &Blueprint, bp2: &Blueprint) {
    // A blueprint always has an empty diff with itself; if someone passes the
    // same blueprint twice it's probably a typo in the caller.
    assert_ne!(
        bp1.id, bp2.id,
        "assert_blueprint_diff_is_empty() called with the same blueprint twice"
    );

    let summary = bp2.diff_since_blueprint(&bp1);
    if summary.has_changes() {
        eprintln!("unexpected blueprint diff:\n{}", summary.display());
        panic!("expected no changes between blueprints");
    }
}

/// Prepares a blueprint generated by the planner for having its contents
/// compared against a saved copy
///
/// This first checks that the blueprint reflects the latest inventory
/// collection, which is the one that the planner used.  Then it replaces the
/// blueprint's timestamps with fixed values so that the output is the same
/// across runs.
fn normalize_blueprint_for_test(
    sim: &ReconfiguratorCliTestState,
    blueprint: &mut Arc<Blueprint>,
) {
    let collection = sim
        .inventory(CollectionId::Latest)
        .expect("latest inventory collection exists");
    assert_eq!(
        blueprint.reflects_collection,
        ReflectsCollection::from(collection),
    );

    let blueprint = Arc::make_mut(blueprint);
    blueprint.time_created = DateTime::<Utc>::UNIX_EPOCH;
    blueprint.reflects_collection = ReflectsCollection::Collection {
        collection_id: collection.id,
        time_started: DateTime::<Utc>::UNIX_EPOCH,
        time_done: DateTime::<Utc>::UNIX_EPOCH,
    };
}

// Generate a ClickhousePolicy ignoring fields we don't care about for
// planner tests
fn clickhouse_policy(mode: ClickhouseMode) -> ClickhousePolicy {
    ClickhousePolicy { version: 0, mode, time_created: Utc::now() }
}

fn get_nexus_ids_at_generation(
    blueprint: &Blueprint,
    generation: NexusGeneration,
) -> BTreeSet<OmicronZoneUuid> {
    blueprint
        .in_service_zones()
        .filter_map(|(_, z)| match &z.zone_type {
            BlueprintZoneType::Nexus(nexus_zone)
                if nexus_zone.nexus_generation == generation =>
            {
                Some(z.id)
            }
            _ => None,
        })
        .collect::<BTreeSet<_>>()
}

/// Many tests want to ensure that if the planner runs again at a particular
/// point (usually the end), it doesn't make any additional changes. There are
/// two different intentions here:
///
/// * The planner is rerun after the current blueprint is executed, any new sled
///   configs are deployed, and an inventory collection has been taken that
///   reflects those deployments. This is `DeployLatestConfigs`.
/// * The planner is rerun with the current blueprint as parent but no other
///   changes (in particular, keeping the same inventory as was used to
///   generatee the parent). This is `InputUnchanged`.
///
/// Most tests should use `DeployLatestConfigs`. Some tests that deal with
/// expungements use `InputUnchanged` instead, because the planner does make
/// (effectively spurious) changes after deploying configs: specifically, it
/// will mark expunged zones as "ready for cleanup" once inventory reports that
/// sleds have received the config that shuts down those expunged zones. Those
/// tests could add extra steps to walk through this stage, but that's largely
/// noise and so don't all bother.
enum AssertPlanningMakesNoChangesMode {
    DeployLatestConfigs,
    InputUnchanged,
}

#[track_caller]
fn sim_assert_planning_makes_no_changes(
    sim: &mut ReconfiguratorCliTestState,
    mode: AssertPlanningMakesNoChangesMode,
) -> Arc<Blueprint> {
    // Get the latest blueprint.
    let blueprint = sim
        .blueprint(BlueprintId::Latest)
        .expect("always have a latest blueprint")
        .clone();

    match mode {
        AssertPlanningMakesNoChangesMode::InputUnchanged => {
            // Nothing to do!
        }
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs => {
            sim_update_collection_from_blueprint(sim, &blueprint);
        }
    }

    let new_blueprint = sim.run_planner().expect("planning succeeded");
    assert_blueprint_diff_is_empty(&blueprint, &new_blueprint);

    new_blueprint
}

/// Asserts that the operator status for `blueprint`'s planning report says
/// that the system is waiting for `service` (and only that service) to recover
fn assert_waiting_on_service_recovery(
    blueprint: &Blueprint,
    service: ZoneKind,
) {
    let BlueprintSource::Planner(report) = &blueprint.source else {
        panic!("expected a blueprint from the planner: {:?}", blueprint.source);
    };
    assert_eq!(
        report.operator_status(QuiesceInfo::Unknown),
        OperatorStatus::WaitingForUpdate(UpdateWait::ServiceRecovery {
            services: BTreeSet::from([service]),
        }),
    );
}

fn wicket_ssh_auth_public_keys(
    generation: WicketSshAuthGeneration,
    key: &str,
) -> WicketSshAuth {
    WicketSshAuth {
        generation,
        kind: WicketSshAuthKind::PublicKeys {
            authorized_keys: BTreeSet::from([key.to_string()]),
            allow_support_keys: false,
        },
    }
}

fn sim_set_wicket_ssh_auth(
    sim: &mut ReconfiguratorCliTestState,
    wicket_ssh_auth: WicketSshAuth,
) {
    sim.change_description("set wicket SSH auth", |desc| {
        desc.set_wicket_ssh_auth(wicket_ssh_auth);
        Ok(())
    })
    .expect("set wicket SSH auth");
}

/// A change to the fleet-wide wicket SSH auth setting is broadcast to every
/// sled (including sleds added after the change).
#[test]
fn test_wicket_ssh_auth_broadcast() {
    static TEST_NAME: &str = "planner_wicket_ssh_auth_broadcast";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system; every sled starts with the initial setting.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();
    assert_eq!(blueprint1.sleds.len(), 3);
    for (sled_id, config) in &blueprint1.sleds {
        assert_eq!(
            config.wicket_ssh_auth,
            WicketSshAuth::initial(),
            "sled {sled_id} should start with the initial setting"
        );
    }

    // Change the setting and plan.
    let new_auth = wicket_ssh_auth_public_keys(
        WicketSshAuthGeneration::new().next(),
        "fake public key",
    );
    sim_set_wicket_ssh_auth(&mut sim, new_auth.clone());
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    // Every sled should have the new setting, and should have had its
    // sled-agent generation bumped (exactly once) so the new config is
    // delivered.
    assert_eq!(blueprint2.sleds.len(), 3);
    for (sled_id, config) in &blueprint2.sleds {
        assert_eq!(
            config.wicket_ssh_auth, new_auth,
            "sled {sled_id} should have the new setting"
        );
        let old_config = &blueprint1.sleds[sled_id];
        assert_eq!(
            config.sled_agent_generation,
            old_config.sled_agent_generation.next(),
            "sled {sled_id} should have had its generation bumped once"
        );
        assert_eq!(
            config.clone().into_in_service_sled_config().wicket_ssh_auth,
            new_auth,
            "sled {sled_id} sled-agent config should have the new setting"
        );
    }
    assert!(
        blueprint2
            .comment
            .contains("updated wicket SSH auth setting on 3 sleds"),
        "unexpected blueprint comment: {:?}",
        blueprint2.comment
    );

    let summary = blueprint2.diff_since_blueprint(&blueprint1);
    println!(
        "1 -> 2 (expected wicket SSH auth change):\n{}",
        summary.display()
    );
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 3);
    assert_contents(
        "tests/output/planner_wicket_ssh_auth_1_2.txt",
        &summary.display().to_string(),
    );

    // Planning again with the same setting should make no further changes.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    // A sled added after the change should start out with the current setting
    // (not the initial one). That isn't a _change_ to the setting, so the
    // blueprint comment shouldn't claim one.
    let new_sled_id = sim.sled_add("add new sled").expect("added sled");
    let blueprint3 = sim.run_planner().expect("planning succeeded");
    assert_eq!(blueprint3.sleds.len(), 4);
    for (sled_id, config) in &blueprint3.sleds {
        assert_eq!(
            config.wicket_ssh_auth, new_auth,
            "sled {sled_id} should have the new setting"
        );
    }
    assert!(blueprint3.sleds.contains_key(&new_sled_id));
    assert!(
        !blueprint3.comment.contains("wicket SSH auth"),
        "unexpected blueprint comment: {:?}",
        blueprint3.comment
    );

    logctx.cleanup_successful();
}

/// Planning fails if the planning input's wicket SSH auth setting is
/// inconsistent with the parent blueprint's.
#[test]
fn test_wicket_ssh_auth_rejects_invalid_input() {
    static TEST_NAME: &str = "planner_wicket_ssh_auth_rejects_invalid_input";
    let logctx = test_setup_log(TEST_NAME);

    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");

    // Move to generation 2.
    let generation2 = WicketSshAuthGeneration::new().next();
    let new_auth = wicket_ssh_auth_public_keys(generation2, "fake public key");
    sim_set_wicket_ssh_auth(&mut sim, new_auth.clone());
    let blueprint2 = sim.run_planner().expect("planning succeeded");
    for (sled_id, config) in &blueprint2.sleds {
        assert_eq!(
            config.wicket_ssh_auth, new_auth,
            "sled {sled_id} should have the new setting"
        );
    }

    // If the planning input goes backwards, planning should fail.
    sim_set_wicket_ssh_auth(&mut sim, WicketSshAuth::initial());
    let err = sim.run_planner().expect_err("planning should fail");
    let err = format!("{err:#}");
    assert!(err.contains("failed to ensure sled"), "unexpected error: {err}");
    assert!(
        err.contains("tried to set older wicket SSH auth generation 1"),
        "unexpected error: {err}"
    );

    // If the planning input has the same generation but different contents,
    // planning should fail.
    sim_set_wicket_ssh_auth(
        &mut sim,
        wicket_ssh_auth_public_keys(generation2, "different fake public key"),
    );
    let err = sim.run_planner().expect_err("planning should fail");
    let err = format!("{err:#}");
    assert!(err.contains("failed to ensure sled"), "unexpected error: {err}");
    assert!(
        err.contains("same generation with different kind"),
        "unexpected error: {err}"
    );

    // Neither failure should have produced a blueprint, and restoring the
    // correct setting should allow planning to succeed again (with no
    // changes).
    sim_set_wicket_ssh_auth(&mut sim, new_auth);
    let latest = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_eq!(latest.parent_blueprint_id, Some(blueprint2.id));

    logctx.cleanup_successful();
}

/// Runs through a basic sequence of blueprints for adding a sled
#[test]
fn test_basic_add_sled() {
    static TEST_NAME: &str = "planner_basic_add_sled";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();
    println!("{}", blueprint1.display());

    // Now run the planner.  It should do nothing because our initial
    // system didn't have any issues that the planner currently knows how to
    // fix.
    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expected no changes):\n{}", summary.display());
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 0);
    assert_eq!(summary.diff.sleds.unchanged().count(), 3);
    assert_eq!(summary.total_zones_added(), 0);
    assert_eq!(summary.total_zones_removed(), 0);
    assert_eq!(summary.total_zones_modified(), 0);
    assert_eq!(summary.total_disks_added(), 0);
    assert_eq!(summary.total_disks_removed(), 0);
    assert_eq!(summary.total_disks_modified(), 0);
    assert_eq!(summary.total_datasets_added(), 0);
    assert_eq!(summary.total_datasets_removed(), 0);
    assert_eq!(summary.total_datasets_modified(), 0);

    // Now add a new sled.
    let new_sled_id = sim.sled_add("add new sled").expect("added sled");

    // Check that the first step is to add an NTP zone
    let blueprint3 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint3.diff_since_blueprint(&blueprint2);
    println!(
        "2 -> 3 (expect new NTP zone on new sled):\n{}",
        summary.display()
    );
    assert_contents(
        "tests/output/planner_basic_add_sled_2_3.txt",
        &summary.display().to_string(),
    );

    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.diff.sleds.added.len(), 1);
    assert_eq!(summary.total_disks_added(), 10);

    // 10 disks added means 40 datasets:
    //
    // - from ActiveSledEditor::ensure_disk, every disk has the following
    //   datasets:
    //   - debug
    //   - zone root
    //   - encrypted local storage
    //   - unencrypted local storage
    //
    // plus one transient zone root for the NTP zone brings it to 41
    assert_eq!(summary.total_datasets_added(), 41);

    let (&sled_id, sled_added) =
        summary.diff.sleds.added.first_key_value().unwrap();
    // We have defined elsewhere that the first generation contains no
    // zones.  So the first one with zones must be newer.  See
    // OmicronZonesConfig::INITIAL_GENERATION.
    assert!(sled_added.sled_agent_generation > SledConfigGeneration::new());
    assert_eq!(*sled_id, new_sled_id);
    assert_eq!(sled_added.zones.len(), 1);
    assert!(matches!(
        sled_added.zones.first().unwrap().kind(),
        ZoneKind::InternalNtp
    ));
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 0);

    // Check that with no change in inventory, the planner makes no changes.
    // It needs to wait for inventory to reflect the new NTP zone before
    // proceeding.
    let blueprint4 = sim.run_planner().expect("planning succeeded");
    assert_blueprint_diff_is_empty(&blueprint3, &blueprint4);

    // Now update the inventory to have the requested NTP zone.
    sim_update_collection_from_blueprint(&mut sim, &blueprint3);

    // Check that the next step is to add Crucible zones
    let blueprint5 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint5.diff_since_blueprint(&blueprint3);
    println!("3 -> 5 (expect Crucible zones):\n{}", summary.display());
    assert_contents(
        "tests/output/planner_basic_add_sled_3_5.txt",
        &summary.display().to_string(),
    );
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 1);
    let sled_id = summary.diff.sleds.modified_keys().next().unwrap();
    assert_eq!(*sled_id, new_sled_id);
    // No removed or modified zones on this sled
    let sled_cfg_diff = &summary.diff.sleds.get_modified(sled_id).unwrap();
    let zones_diff = sled_cfg_diff.diff_pair().zones;
    assert!(zones_diff.removed.is_empty());
    assert_eq!(zones_diff.modified().count(), 0);
    // 10 crucible zones addeed
    assert_eq!(
        sled_cfg_diff.after.sled_agent_generation,
        sled_cfg_diff.before.sled_agent_generation.next()
    );

    assert_eq!(zones_diff.added.len(), 10);
    for zone in &zones_diff.added {
        if zone.kind() != ZoneKind::Crucible {
            panic!("unexpectedly added a non-Crucible zone: {zone:?}");
        }
    }

    // Check that there are no more steps once the Crucible zones are deployed.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Check that the planner will add more Nexus zones to a single sled, if
/// needed
#[test]
fn test_add_multiple_nexus_to_one_sled() {
    static TEST_NAME: &str = "planner_add_multiple_nexus_to_one_sled";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system with one sled and one Nexus instance as a
    // starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| Ok(builder.nsleds(1).nexus_count(1)))
        .expect("loaded example system");

    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // This blueprint should only have 1 Nexus instance on the one sled we
    // kept.
    assert_eq!(blueprint1.sleds.len(), 1);
    let sled_id = blueprint1.sleds().next().unwrap();
    assert_eq!(
        blueprint1
            .sleds
            .get(&sled_id)
            .unwrap()
            .zones
            .iter()
            .filter(|z| z.zone_type.is_nexus())
            .count(),
        1
    );

    // Change the policy to 5 Nexus zones and only a single internal DNS zone.
    // (The default policy for internal DNS is higher than one, and we don't
    // want that to pollute our diffs below.)
    let target_nexus_zone_count = 5;
    sim.change_description("update target zone counts", |desc| {
        desc.set_target_nexus_zone_count(target_nexus_zone_count)
            .set_target_internal_dns_zone_count(1);
        Ok(())
    })
    .expect("changed policy");

    // Now run the planner.  It should add additional Nexus zones to the
    // one sled we have.
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    let summary = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (added additional Nexus zones):\n{}", summary.display());
    assert_eq!(
        *summary.diff.external_networking_generation.after,
        summary.diff.external_networking_generation.before.next(),
    );
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 1);
    let (changed_sled_id, changed_sled) =
        summary.diff.sleds.modified().next().unwrap();

    assert_eq!(*changed_sled_id, sled_id);
    assert_eq!(changed_sled.diff_pair().datasets.added.len(), 4);

    let zones_added = &summary
        .diff
        .sleds
        .get_modified(&sled_id)
        .unwrap()
        .diff_pair()
        .zones
        .added;
    assert_eq!(zones_added.len(), target_nexus_zone_count - 1);
    for zone in zones_added {
        if zone.kind() != ZoneKind::Nexus {
            panic!("unexpectedly added a non-Nexus zone: {zone:?}");
        }
    }

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Check that the planner will spread additional Nexus zones out across
/// sleds as it adds them
#[test]
fn test_spread_additional_nexus_zones_across_sleds() {
    static TEST_NAME: &str =
        "planner_spread_additional_nexus_zones_across_sleds";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // This blueprint should only have 3 Nexus zones: one on each sled.
    assert_eq!(blueprint1.sleds.len(), 3);
    for sled_config in blueprint1.sleds.values() {
        assert_eq!(
            sled_config.zones.iter().filter(|z| z.zone_type.is_nexus()).count(),
            1
        );
    }

    // Now run the planner with a high number of target Nexus zones.
    sim.change_description("update target zone counts", |desc| {
        desc.set_target_nexus_zone_count(14);
        Ok(())
    })
    .expect("changed policy");
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    let summary = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (added additional Nexus zones):\n{}", summary.display());
    assert_eq!(
        *summary.diff.external_networking_generation.after,
        summary.diff.external_networking_generation.before.next(),
    );
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 3);

    // All 3 sleds should get additional Nexus zones. We expect a total of
    // 11 new Nexus zones, which should be spread evenly across the three
    // sleds (two should get 4 and one should get 3).
    let mut total_new_nexus_zones = 0;
    for (sled_id, modified_sled) in summary.diff.sleds.modified() {
        let zones_diff = &modified_sled.diff_pair().zones;
        assert!(zones_diff.removed.is_empty());
        assert_eq!(zones_diff.modified().count(), 0);
        let zones_added = &zones_diff.added;
        match zones_added.len() {
            n @ (3 | 4) => {
                total_new_nexus_zones += n;
            }
            n => {
                panic!("unexpected number of zones added to {sled_id}: {n}")
            }
        }
        for zone in zones_added {
            if zone.kind() != ZoneKind::Nexus {
                panic!("unexpectedly added a non-Nexus zone: {zone:?}");
            }
        }
    }
    assert_eq!(total_new_nexus_zones, 11);

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Check that the planner will spread additional internal DNS zones out across
/// sleds as it adds them
#[test]
fn test_spread_internal_dns_zones_across_sleds() {
    static TEST_NAME: &str = "planner_spread_internal_dns_zones_across_sleds";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // This blueprint should have exactly 3 internal DNS zones: one on each
    // sled.
    assert_eq!(blueprint1.sleds.len(), 3);
    for sled_config in blueprint1.sleds.values() {
        assert_eq!(
            sled_config
                .zones
                .iter()
                .filter(|z| z.zone_type.is_internal_dns())
                .count(),
            1
        );
    }

    // Try to run the planner with a high number of internal DNS zones;
    // it will fail because the target is > INTERNAL_DNS_REDUNDANCY.
    {
        // TODO-cleanup Once https://github.com/oxidecomputer/omicron/pull/9365
        // lands, we should remove `sim'` `Clone` impl and use the operation log
        // to go back to previous states for this test.
        let mut sim = sim.clone();
        sim.change_description("change policy", |desc| {
            desc.set_target_internal_dns_zone_count(14);
            Ok(())
        })
        .expect("changed policy");

        match sim.run_planner() {
            Ok(_) => panic!("unexpected success"),
            Err(err) => {
                let err = InlineErrorChain::new(&*err).to_string();
                assert!(
                    err.contains(
                        "no reserved subnets available for internal DNS"
                    ),
                    "unexpected error: {err}"
                );
            }
        }
    }

    // Expunge two of the internal DNS zones; the planner should put new
    // zones back in their places.
    let zones_to_expunge = blueprint1
        .in_service_zones()
        .filter_map(|(sled_id, zone)| {
            zone.zone_type.is_internal_dns().then_some((sled_id, zone.id))
        })
        .take(2);
    let mut nexpunged = 0;
    let blueprint2 = sim
        .blueprint_edit_latest("expunge 2 internal DNS zones", |builder| {
            for (sled_id, zone_id) in zones_to_expunge {
                builder
                    .sled_expunge_zone(sled_id, zone_id)
                    .expect("expunged zone");
                builder
                    .sled_mark_expunged_zone_ready_for_cleanup(sled_id, zone_id)
                    .expect("marked zone ready for cleanup");
                nexpunged += 1;
            }
            Ok(())
        })
        .expect("expunged zones");
    assert_eq!(
        blueprint1.external_networking_generation,
        blueprint2.external_networking_generation
    );
    assert_eq!(nexpunged, 2);

    // Deploy this blueprint and generate a new inventory from it.
    sim_update_collection_from_blueprint(&mut sim, &blueprint2);

    // The planner should put new zones back in their places.
    let blueprint3 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint3.diff_since_blueprint(&blueprint2);
    println!(
        "2 -> 3 (added additional internal DNS zones):\n{}",
        summary.display()
    );
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 2);

    // 2 sleds should each get 1 additional internal DNS zone.
    let mut total_new_zones = 0;
    for (sled_id, modified_sled) in summary.diff.sleds.modified() {
        let zones_diff = &modified_sled.diff_pair().zones;
        assert!(zones_diff.removed.is_empty());
        assert_eq!(zones_diff.modified().count(), 0);
        let zones_added = &zones_diff.added;
        match zones_added.len() {
            0 => {}
            n @ 1 => {
                total_new_zones += n;
            }
            n => {
                panic!("unexpected number of zones added to {sled_id}: {n}")
            }
        }
        for zone in zones_added {
            assert_eq!(
                zone.kind(),
                ZoneKind::InternalDns,
                "unexpectedly added a non-internal-DNS zone: {zone:?}"
            );
        }
    }
    assert_eq!(total_new_zones, 2);

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Check that the planner will reuse external IPs that were previously
/// assigned to expunged zones
#[test]
fn test_reuse_external_ips_from_expunged_zones() {
    static TEST_NAME: &str = "planner_reuse_external_ips_from_expunged_zones";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Expunge the first sled we see, which will result in a Nexus external
    // IP no longer being associated with a running zone, and a new Nexus
    // zone being added to one of the two remaining sleds.
    let sled_id = blueprint1.sleds().next().expect("at least one sled");
    sim.sled_expunge("expunge first sled", sled_id).expect("expunged sled");

    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expunged sled):\n{}", diff.display());

    // The expunged sled should have an expunged Nexus zone.
    let zone = blueprint2.sleds[&sled_id]
        .zones
        .iter()
        .find(|zone| matches!(zone.zone_type, BlueprintZoneType::Nexus(_)))
        .expect("no nexus zone found");
    assert_eq!(
        zone.disposition,
        BlueprintZoneDisposition::Expunged {
            as_of_generation: blueprint2.sleds[&sled_id].sled_agent_generation,
            ready_for_cleanup: true,
        }
    );

    // Expunging a Nexus zone changes the external networking config, so should
    // bump the generation.
    assert_eq!(
        diff.after.external_networking_generation,
        diff.before.external_networking_generation.next(),
    );

    // Set the target Nexus zone count to one that will completely exhaust
    // the service IP pool. This will force reuse of the IP that was
    // allocated to the expunged Nexus zone.
    sim.change_description("adjust target Nexus count", |desc| {
        let num_available_external_ips = desc
            .external_ip_policy()
            .clone()
            .into_non_external_dns_ips()
            .count();
        desc.set_target_nexus_zone_count(num_available_external_ips);
        Ok(())
    })
    .expect("updated target Nexus count");

    let blueprint3 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint3.diff_since_blueprint(&blueprint2);
    println!("2 -> 3 (maximum Nexus):\n{}", diff.display());

    // Planning succeeded, but let's prove that we reused the IP address!
    let expunged_ip = zone
        .zone_type
        .external_networking()
        .unwrap()
        .external_ips()
        .next()
        .unwrap()
        .ip();
    let new_zone = blueprint3
        .sleds
        .values()
        .flat_map(|c| c.zones.iter())
        .find(|zone| {
            zone.disposition == BlueprintZoneDisposition::InService
                && zone.zone_type.external_networking().map_or(false, |net| {
                    net.external_ips().any(|ip| expunged_ip == ip.ip())
                })
        })
        .expect("couldn't find that the external IP was reused");
    println!(
        "zone {} reused external IP {} from expunged zone {}",
        new_zone.id, expunged_ip, zone.id
    );

    // This changes the external networking config again.
    assert_eq!(
        diff.after.external_networking_generation,
        diff.before.external_networking_generation.next(),
    );

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Check that the planner will reuse external DNS IPs that were
/// previously assigned to expunged zones
#[test]
fn test_reuse_external_dns_ips_from_expunged_zones() {
    static TEST_NAME: &str =
        "planner_reuse_external_dns_ips_from_expunged_zones";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Change the policy: add some external DNS IPs.
    let external_dns_ips = ["10.0.0.1", "10.0.0.2", "10.0.0.3"].map(|addr| {
        addr.parse::<Ipv4Addr>().expect("can't parse external DNS IP address")
    });
    let external_ip_policy = sim
        .change_description("add external DNS IPs to policy", |desc| {
            // We should not be able to add any external DNS zones yet,
            // because we haven't give it any addresses (which currently
            // come only from RSS). This is not an error, though.
            assert!(desc.external_ip_policy().external_dns_ips().is_empty());
            let mut external_networking_alloc =
                ExternalNetworkingAllocator::from_blueprint(
                    &blueprint1,
                    desc.external_ip_policy(),
                )
                .expect("constructed allocator");
            external_networking_alloc
                .for_new_external_dns()
                .expect_err("should not have available IPs for external DNS");

            let mut ip_policy =
                desc.external_ip_policy().clone().into_builder();

            // Add a "service IP pool" covering our external DNS IP range.
            ip_policy
                .push_service_pool_ipv4_range(
                    Ipv4Range::new(external_dns_ips[0], external_dns_ips[2])
                        .unwrap(),
                )
                .unwrap();
            // Set these IPs as "for external DNS".
            for ip in external_dns_ips {
                ip_policy.add_external_dns_ip(ip.into()).unwrap();
            }

            let external_ip_policy = ip_policy.build();
            desc.set_external_ip_policy(external_ip_policy.clone());

            Ok(external_ip_policy)
        })
        .expect("added external DNS IPs to policy");

    // Manually place 3 external DNS zones: two on sled_1 and one on sled_2.
    let (sled_1, sled_2) = {
        let mut sleds = blueprint1.sleds();
        (
            sleds.next().expect("at least one sled"),
            sleds.next().expect("at least two sleds"),
        )
    };
    let blueprint1a = sim
        .blueprint_edit_latest("add external DNS zones", |blueprint_builder| {
            let mut external_networking_alloc =
                ExternalNetworkingAllocator::from_current_zones(
                    &blueprint_builder,
                    &external_ip_policy,
                )
                .expect("constructed allocator");
            blueprint_builder
                .sled_add_zone_external_dns(
                    sled_1,
                    BlueprintZoneImageSource::InstallDataset,
                    external_networking_alloc
                        .for_new_external_dns()
                        .expect("got IP for external DNS"),
                )
                .expect("added external DNS zone");
            blueprint_builder
                .sled_add_zone_external_dns(
                    sled_1,
                    BlueprintZoneImageSource::InstallDataset,
                    external_networking_alloc
                        .for_new_external_dns()
                        .expect("got IP for external DNS"),
                )
                .expect("added external DNS zone");
            blueprint_builder
                .sled_add_zone_external_dns(
                    sled_2,
                    BlueprintZoneImageSource::InstallDataset,
                    external_networking_alloc
                        .for_new_external_dns()
                        .expect("got IP for external DNS"),
                )
                .expect("added external DNS zone");

            Ok(())
        })
        .expect("built new blueprint");

    assert_eq!(
        blueprint1a
            .in_service_zones()
            .filter(|(_, zone)| zone.zone_type.is_external_dns())
            .count(),
        3,
        "can't find external DNS zones in new blueprint"
    );
    assert_eq!(
        blueprint1a.external_networking_generation,
        blueprint1.external_networking_generation.next(),
    );

    // Plan with external DNS.
    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (added external DNS zones):\n{}", diff.display());

    // This blueprint should have three external DNS zones.
    assert_eq!(
        blueprint2
            .in_service_zones()
            .filter(|(_, zone)| zone.zone_type.is_external_dns())
            .count(),
        3,
        "can't find external DNS zones in planned blueprint"
    );
    assert_eq!(
        diff.after.external_networking_generation,
        diff.before.external_networking_generation.next(),
    );

    // Expunge the first sled and re-plan. That gets us two expunged
    // external DNS zones; two external DNS zones should then be added to
    // the remaining sleds.
    sim.sled_expunge("expunge sled with 2 external DNS zones", sled_1)
        .expect("expunged sled");
    let blueprint3 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint3.diff_since_blueprint(&blueprint2);
    println!("2 -> 3 (expunged sled):\n{}", diff.display());
    assert_eq!(
        blueprint3.sleds[&sled_1]
            .zones
            .iter()
            .filter(|zone| {
                zone.disposition
                    == BlueprintZoneDisposition::Expunged {
                        as_of_generation: blueprint3.sleds[&sled_1]
                            .sled_agent_generation,
                        ready_for_cleanup: true,
                    }
                    && zone.zone_type.is_external_dns()
            })
            .count(),
        2
    );
    assert_eq!(
        diff.after.external_networking_generation,
        diff.before.external_networking_generation.next(),
    );

    // The IP addresses of the new external DNS zones should be the
    // same as the original set that we set up.
    let mut ips = blueprint3
        .in_service_zones()
        .filter_map(|(_id, zone)| {
            zone.zone_type.is_external_dns().then(|| {
                zone.zone_type
                    .external_networking()
                    .unwrap()
                    .external_ips()
                    .next()
                    .unwrap()
                    .ip()
            })
        })
        .collect::<Vec<IpAddr>>();
    ips.sort();
    assert_eq!(
        ips, external_dns_ips,
        "wrong addresses for new external DNS zones"
    );

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_crucible_allocation_skips_nonprovisionable_disks() {
    static TEST_NAME: &str =
        "planner_crucible_allocation_skips_nonprovisionable_disks";
    let logctx = test_setup_log(TEST_NAME);

    // Create an example system with a single sled, a single Nexus, and a single
    // internal DNS to avoid churn unrelated to this test.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| {
        builder.nsleds(1).nexus_count(1).internal_dns_count(1)
    })
    .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();
    let sled_id = blueprint1.sleds().next().expect("1 sled");

    // Make generated disk ids deterministic
    let mut disk_rng = TypedUuidRng::from_seed(TEST_NAME, "NewPhysicalDisks");
    let mut new_sled_disk = |policy| SledDisk {
        disk_identity: DiskIdentity {
            vendor: "test-vendor".to_string(),
            serial: "test-serial".to_string(),
            model: "test-model".to_string(),
        },
        disk_id: PhysicalDiskUuid::from(disk_rng.next()),
        policy,
        state: PhysicalDiskState::Active,
    };

    // Inject some new disks into the input.
    //
    // These counts are arbitrary, as long as they're non-zero
    // for the sake of the test.

    const NEW_IN_SERVICE_DISKS: usize = 2;
    const NEW_EXPUNGED_DISKS: usize = 1;

    let mut zpool_rng = TypedUuidRng::from_seed(TEST_NAME, "NewZpools");
    sim.change_description("add new disks", |desc| {
        let resources =
            desc.get_sled_mut(sled_id).expect("sled exists").resources_mut();
        for _ in 0..NEW_IN_SERVICE_DISKS {
            resources.zpools.insert(
                ZpoolUuid::from(zpool_rng.next()),
                new_sled_disk(PhysicalDiskPolicy::InService),
            );
        }
        for _ in 0..NEW_EXPUNGED_DISKS {
            resources.zpools.insert(
                ZpoolUuid::from(zpool_rng.next()),
                new_sled_disk(PhysicalDiskPolicy::Expunged),
            );
        }
        Ok(())
    })
    .expect("added new disks");

    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (some new disks, one expunged):\n{}", summary.display());
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.diff.sleds.modified().count(), 1);

    // We should be adding a Crucible zone for each new in-service disk.
    assert_eq!(summary.total_zones_added(), NEW_IN_SERVICE_DISKS);
    assert_eq!(summary.total_zones_removed(), 0);
    assert_eq!(summary.total_disks_added(), NEW_IN_SERVICE_DISKS);
    assert_eq!(summary.total_disks_removed(), 0);

    // From ActiveSledEditor::ensure_disk, each disk gets the following
    // datasets:
    //
    // - Zone Root
    // - Debug
    // - encrypted Local Storage
    // - unencrypted Local Storage
    //
    // Plus (due to adding a Crucible zone):
    // - 1 for the Crucible Agent
    // - Transient Crucible Zone Root
    //
    // So six per disk
    assert_eq!(summary.total_datasets_added(), NEW_IN_SERVICE_DISKS * 6);
    assert_eq!(summary.total_datasets_removed(), 0);
    assert_eq!(summary.total_datasets_modified(), 0);

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_dataset_settings_modified_in_place() {
    static TEST_NAME: &str = "planner_dataset_settings_modified_in_place";
    let logctx = test_setup_log(TEST_NAME);

    // Create an example system with a single sled and a single Nexus.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| Ok(builder.nsleds(1).nexus_count(1)))
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();
    let sled_id = blueprint1.sleds().next().expect("1 sled");

    // Manually update the blueprint to report an abnormal "Debug dataset"
    let blueprint1a = sim
        .blueprint_edit_latest_raw("change dataset properties", |blueprint| {
            let sled_config = blueprint.sleds.get_mut(&sled_id).unwrap();
            let mut dataset_config = sled_config
                .datasets
                .iter_mut()
                .find(|config| {
                    matches!(
                        config.kind,
                        omicron_common::disk::DatasetKind::Debug
                    )
                })
                .expect("No debug dataset found");

            // These values are out-of-sync with what the blueprint will
            // typically enforce.
            dataset_config.quota = None;
            dataset_config.reservation = Some(ByteCount::from_gibibytes_u32(1));

            Ok(())
        })
        .expect("changed properties");

    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint2.diff_since_blueprint(&blueprint1a);
    println!("1 -> 2 (modify a dataset):\n{}", summary.display());
    assert_contents(
        "tests/output/planner_dataset_settings_modified_in_place_1_2.txt",
        &summary.display().to_string(),
    );

    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 1);

    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.total_zones_added(), 0);
    assert_eq!(summary.total_zones_removed(), 0);
    assert_eq!(summary.total_zones_modified(), 0);
    assert_eq!(summary.total_disks_added(), 0);
    assert_eq!(summary.total_disks_removed(), 0);
    assert_eq!(summary.total_disks_modified(), 0);
    assert_eq!(summary.total_datasets_added(), 0);
    assert_eq!(summary.total_datasets_removed(), 0);
    assert_eq!(summary.total_datasets_modified(), 1);

    logctx.cleanup_successful();
}

#[test]
fn test_disk_add_expunge_decommission() {
    static TEST_NAME: &str = "planner_disk_add_expunge_decommission";
    let logctx = test_setup_log(TEST_NAME);

    // Create an example system with two sleds. We're going to expunge one
    // of these sleds.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| {
        builder.nsleds(2).internal_dns_count(1)
    })
    .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // The initial blueprint configuration has generation 2
    let (sled_id, sled_config) = blueprint1.sleds.first_key_value().unwrap();
    assert_eq!(
        sled_config.sled_agent_generation,
        SledConfigGeneration::from_u32(2)
    );

    // All disks should have an `InService` disposition and `Active` state
    for disk in &sled_config.disks {
        assert_eq!(
            disk.disposition,
            BlueprintPhysicalDiskDisposition::InService
        );
    }

    // Let's expunge a disk. Its disposition should change to `Expunged`
    // but its state should remain active.
    let expunged_disk_id = sim
        .change_description("expunge one disk", |desc| {
            let expunged_disk = desc
                .get_sled_mut(*sled_id)
                .unwrap()
                .resources_mut()
                .zpools
                .iter_mut()
                // Skip over the first disk - this is the one which hosts
                // many of our zones, like Nexus, and is more complicated
                // to expunge.
                .nth(1)
                .unwrap()
                .1;
            expunged_disk.policy = PhysicalDiskPolicy::Expunged;
            Ok(expunged_disk.disk_id)
        })
        .expect("expunged disk");

    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expunge a disk):\n{}", diff.display());

    let sled_config = &blueprint2.sleds.first_key_value().unwrap().1;

    // The generation goes from 2 -> 3
    assert_eq!(
        sled_config.sled_agent_generation,
        SledConfigGeneration::from_u32(3)
    );
    // One disk should have it's disposition set to
    // `Expunged{ready_for_cleanup: false, ..}`.
    for disk in &sled_config.disks {
        if disk.id == expunged_disk_id {
            assert!(matches!(
                disk.disposition,
                BlueprintPhysicalDiskDisposition::Expunged {
                    ready_for_cleanup: false,
                    ..
                }
            ));
        } else {
            assert_eq!(
                disk.disposition,
                BlueprintPhysicalDiskDisposition::InService
            );
        }
        println!("{disk:?}");
    }

    // We haven't updated the inventory, so no changes should be made
    let blueprint2a = sim.run_planner().expect("planning succeeded");
    assert_blueprint_diff_is_empty(&blueprint2, &blueprint2a);

    // Let's update the inventory to reflect that the sled-agent
    // has learned about the expungement.
    sim_update_collection_from_blueprint(&mut sim, &blueprint2);

    let blueprint3 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint3.diff_since_blueprint(&blueprint2);
    println!("2 -> 3 (decommission a disk):\n{}", diff.display());

    let sled_config = &blueprint3.sleds.first_key_value().unwrap().1;

    // The config generation does not change, as decommissioning doesn't
    // bump the generation.
    //
    // The reason for this is because the generation is there primarily to
    // inform the sled-agent that it has work to do, but decommissioning
    // doesn't trigger any sled-agent changes.
    assert_eq!(
        sled_config.sled_agent_generation,
        SledConfigGeneration::from_u32(3)
    );
    // One disk should have its disposition set to
    // `Expunged{ready_for_cleanup: true, ..}`.
    for disk in &sled_config.disks {
        if disk.id == expunged_disk_id {
            assert_matches!(
                disk.disposition,
                BlueprintPhysicalDiskDisposition::Expunged {
                    ready_for_cleanup: true,
                    ..
                }
            );
        } else {
            assert_eq!(
                disk.disposition,
                BlueprintPhysicalDiskDisposition::InService
            );
        }
        println!("{disk:?}");
    }

    // Now let's expunge a sled via the planning input. All disks should get
    // expunged and decommissioned in the same planning round. We also have
    // to manually expunge all the disks via policy, which would happen in a
    // database transaction when an operator expunges a sled.
    //
    // We don't rely on the sled-agents learning about expungement to
    // decommission because by definition expunging a sled means it's
    // already gone.
    sim.sled_expunge("expunge full sled", *sled_id).expect("expunged sled");
    let blueprint4 = sim.run_planner().expect("planning succeeded");

    let diff = blueprint4.diff_since_blueprint(&blueprint3);
    println!(
        "3 -> 4 (expunge and decommission all disks):\n{}",
        diff.display()
    );

    let sled_config = &blueprint4.sleds.first_key_value().unwrap().1;

    // The config generation goes from 3 -> 4
    assert_eq!(
        sled_config.sled_agent_generation,
        SledConfigGeneration::from_u32(4)
    );
    // We should still have 10 disks
    assert_eq!(sled_config.disks.len(), 10);
    // All disks should have their disposition set to
    // `Expunged{ready_for_cleanup: true, ..}`.
    for disk in &sled_config.disks {
        assert!(matches!(
            disk.disposition,
            BlueprintPhysicalDiskDisposition::Expunged {
                ready_for_cleanup: true,
                ..
            }
        ));
        println!("{disk:?}");
    }

    logctx.cleanup_successful();
}

#[test]
fn test_disk_expungement_removes_zones_durable_zpool() {
    static TEST_NAME: &str =
        "planner_disk_expungement_removes_zones_durable_zpool";
    let logctx = test_setup_log(TEST_NAME);

    // Create an example system with a single sled
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| {
        builder.nsleds(1).nexus_count(1).internal_dns_count(1)
    })
    .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();
    let sled_id = blueprint1.sleds().next().expect("1 sled");

    // The example system should be assigning crucible zones to each
    // in-service disk. When we expunge one of these disks, the planner
    // should remove the associated zone.
    //
    // Find a disk which is only used by a single zone, if one exists.
    //
    // If we don't do this, we might select a physical disk supporting
    // multiple zones of distinct types.
    let mut zpool_by_zone_usage = HashMap::new();
    for sled in blueprint1.sleds.values() {
        for zone in &sled.zones {
            let pool = &zone.filesystem_pool;
            zpool_by_zone_usage
                .entry(pool.id())
                .and_modify(|count| *count += 1)
                .or_insert_with(|| 1);
        }
    }
    sim.change_description("expunge disk with 1 zone", |desc| {
        let (_, disk) = desc
            .get_sled_mut(sled_id)
            .unwrap()
            .resources_mut()
            .zpools
            .iter_mut()
            .find(|(zpool_id, _disk)| {
                *zpool_by_zone_usage.get(*zpool_id).unwrap() == 1
            })
            .expect("Couldn't find zpool only used by a single zone");
        disk.policy = PhysicalDiskPolicy::Expunged;
        Ok(())
    })
    .expect("expunged disk");

    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expunge a disk):\n{}", summary.display());
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 1);

    // We should be removing a single zone, associated with the Crucible
    // using that device.
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.total_zones_added(), 0);
    assert_eq!(summary.total_zones_removed(), 0);
    assert_eq!(summary.total_zones_modified(), 1);
    assert_eq!(summary.total_disks_added(), 0);
    assert_eq!(summary.total_disks_removed(), 0);
    assert_eq!(summary.total_datasets_added(), 0);
    // NOTE: Expunging a disk doesn't immediately delete datasets; see the
    // "decommissioned_disk_cleaner" background task for more context.
    assert_eq!(summary.total_datasets_removed(), 0);

    // The disposition has changed from `InService` to `Expunged` for the 6
    // datasets (debug, zone root, encrypted local storage, unencrypted local
    // storage, crucible zone root, and crucible agent) on this sled.
    assert_eq!(summary.total_datasets_modified(), 6);
    // We don't know the expected name, other than the fact it's a crucible zone
    let test_transient_zone_kind = DatasetKind::TransientZone {
        name: "some-crucible-zone-name".to_string(),
    };
    let mut expected_kinds = BTreeSet::from_iter([
        DatasetKind::Crucible,
        DatasetKind::Debug,
        DatasetKind::TransientZoneRoot,
        DatasetKind::LocalStorage,
        DatasetKind::LocalStorageUnencrypted,
        test_transient_zone_kind.clone(),
    ]);
    let mut modified_sled_configs = Vec::new();
    for modified_sled in summary.diff.sleds.modified_values_diff() {
        for modified in modified_sled.datasets.modified_diff() {
            assert_eq!(
                *modified.disposition.before,
                BlueprintDatasetDisposition::InService
            );
            assert_eq!(
                *modified.disposition.after,
                BlueprintDatasetDisposition::Expunged
            );
            if let DatasetKind::TransientZone { name } = &modified.kind.before {
                assert!(name.starts_with("oxz_crucible"));
                assert!(expected_kinds.remove(&test_transient_zone_kind));
            } else {
                assert!(expected_kinds.remove(&modified.kind.before));
            }
        }
        modified_sled_configs.push(modified_sled);
    }
    assert!(expected_kinds.is_empty());

    assert_eq!(modified_sled_configs.len(), 1);
    let modified_sled_config = modified_sled_configs.pop().unwrap();
    assert!(modified_sled_config.zones.added.is_empty());
    assert!(modified_sled_config.zones.removed.is_empty());
    let mut modified_zones =
        modified_sled_config.zones.modified_diff().collect::<Vec<_>>();
    assert_eq!(modified_zones.len(), 1);
    let modified_zone = modified_zones.pop().unwrap();
    assert!(
        modified_zone.zone_type.before.is_crucible(),
        "Expected the modified zone to be a Crucible zone, \
             but it was: {:?}",
        modified_zone.zone_type.before.kind()
    );
    assert_eq!(
        *modified_zone.disposition.after,
        BlueprintZoneDisposition::Expunged {
            as_of_generation: modified_sled_config
                .sled_agent_generation
                .before
                .next(),
            ready_for_cleanup: false,
        },
        "Should have expunged this zone"
    );

    // Let's update the inventory to reflect that the sled-agent
    // has learned about the expungement. Re-planning should flip the
    // `ready_for_cleanup` bit to true for our modified zone.
    sim_update_collection_from_blueprint(&mut sim, &blueprint2);
    let blueprint3 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint3.diff_since_blueprint(&blueprint2);
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.total_zones_added(), 0);
    assert_eq!(summary.total_zones_removed(), 0);
    assert_eq!(summary.total_zones_modified(), 1);
    let bp3_modified_sled =
        summary.diff.sleds.modified_values_diff().next().unwrap();
    assert!(bp3_modified_sled.zones.added.is_empty());
    assert!(bp3_modified_sled.zones.removed.is_empty());
    let mut bp3_modified_zones =
        bp3_modified_sled.zones.modified_diff().collect::<Vec<_>>();
    assert_eq!(bp3_modified_zones.len(), 1);
    let bp3_modified_zone = bp3_modified_zones.pop().unwrap();
    assert!(
        bp3_modified_zone.zone_type.before.is_crucible(),
        "Expected the modified zone to be a Crucible zone, \
             but it was: {:?}",
        bp3_modified_zone.zone_type.before.kind()
    );
    assert_eq!(
        *bp3_modified_zone.disposition.after,
        BlueprintZoneDisposition::Expunged {
            as_of_generation: modified_sled_config
                .sled_agent_generation
                .before
                .next(),
            ready_for_cleanup: true,
        },
        "Should have marked this zone ready for cleanup"
    );

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_disk_expungement_removes_zones_transient_filesystem() {
    static TEST_NAME: &str =
        "planner_disk_expungement_removes_zones_transient_filesystem";
    let logctx = test_setup_log(TEST_NAME);

    // Create an example system with a single sled
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| Ok(builder.nsleds(1).nexus_count(2)))
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();
    let sled_id = blueprint1.sleds().next().expect("1 sled");

    // Find whatever pool NTP was using
    let pool_to_expunge = blueprint1
        .sleds
        .iter()
        .find_map(|(_, sled_config)| {
            for zone_config in &sled_config.zones {
                if zone_config.zone_type.is_ntp() {
                    return Some(zone_config.filesystem_pool);
                }
            }
            None
        })
        .expect("No NTP zone pool?");

    // This is mostly for test stability across "example system" changes:
    // Find all the zones using this same zpool.
    let mut zones_on_pool = BTreeSet::new();
    let mut zone_kinds_on_pool = BTreeMap::<_, usize>::new();
    for (_, zone_config) in blueprint1.in_service_zones() {
        if pool_to_expunge == zone_config.filesystem_pool {
            zones_on_pool.insert(zone_config.id);
            *zone_kinds_on_pool
                .entry(zone_config.zone_type.kind())
                .or_default() += 1;
        }
    }
    assert!(
        !zones_on_pool.is_empty(),
        "We should be expunging at least one zone using this zpool"
    );

    // For that pool, find the physical disk behind it, and mark it
    // expunged.
    sim.change_description("expunge disk hosting NTP", |desc| {
        desc.get_sled_mut(sled_id)
            .unwrap()
            .resources_mut()
            .zpools
            .get_mut(&pool_to_expunge.id())
            .unwrap()
            .policy = PhysicalDiskPolicy::Expunged;
        Ok(())
    })
    .expect("expunged disk");

    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expunge a disk):\n{}", summary.display());
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 1);

    // No zones should have been removed from the blueprint entirely.
    assert_eq!(summary.total_zones_removed(), 0);

    // We should have expunged all the zones on this pool.
    let mut zones_expunged = BTreeSet::new();
    for sled in summary.diff.sleds.modified_values_diff() {
        let expected_generation =
            sled.sled_agent_generation.diff_pair().before.next();
        for z in sled.zones.modified() {
            assert_eq!(
                z.after().disposition,
                BlueprintZoneDisposition::Expunged {
                    as_of_generation: expected_generation,
                    ready_for_cleanup: false,
                },
                "Should have expunged this zone"
            );
            zones_expunged.insert(z.after().id);
        }
    }
    assert_eq!(zones_on_pool, zones_expunged);

    // We also should have added back a new zone for each kind that was
    // removed, except the Crucible zone (which is specific to the disk) and
    // the internal DNS zone (which can't be replaced until the original
    // zone is ready for cleanup per inventory). Remove these from our
    // original counts, then check against the added zones count.
    assert_eq!(zone_kinds_on_pool.remove(&ZoneKind::Crucible), Some(1));
    assert_eq!(zone_kinds_on_pool.remove(&ZoneKind::InternalDns), Some(1));
    let mut zone_kinds_added = BTreeMap::new();
    for sled in summary.diff.sleds.modified_values_diff() {
        for z in &sled.zones.added {
            *zone_kinds_added.entry(z.zone_type.kind()).or_default() += 1_usize;
        }
    }
    assert_eq!(zone_kinds_on_pool, zone_kinds_added);

    // Test a no-op planning iteration. We use `InputUnchanged` here because if
    // we deploy the configs, the planner _will_ make changes (marking the
    // expunged zones as ready for cleanup).
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    logctx.cleanup_successful();
}

/// Check that the planner will skip non-provisionable sleds when allocating
/// extra Nexus zones
#[test]
fn test_nexus_allocation_skips_nonprovisionable_sleds() {
    static TEST_NAME: &str =
        "planner_nexus_allocation_skips_nonprovisionable_sleds";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    //
    // Request two extra sleds here so we test non-provisionable, expunged,
    // and decommissioned sleds. (When we add more kinds of
    // non-provisionable states in the future, we'll have to add more
    // sleds.)
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| Ok(builder.nsleds(5).nexus_count(5)))
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // This blueprint should only have 5 Nexus zones: one on each sled.
    assert_eq!(blueprint1.sleds.len(), 5);
    for sled_config in blueprint1.sleds.values() {
        assert_eq!(
            sled_config.zones.iter().filter(|z| z.zone_type.is_nexus()).count(),
            1
        );
    }

    // Arbitrarily choose some of the sleds and mark them non-provisionable
    // in various ways.
    let nonprovisionable_sled_id;
    let expunged_sled_id;
    let decommissioned_sled_id;
    {
        let mut sleds_iter = blueprint1.sleds();
        nonprovisionable_sled_id = sleds_iter.next().unwrap();
        expunged_sled_id = sleds_iter.next().unwrap();
        decommissioned_sled_id = sleds_iter.next().unwrap();
    }

    // We need to mark the decommissioned sled as such in the blueprint; it's
    // not possible (outside of tests!) to have the database record a sled in
    // the `Decommissioned` state without a blueprint having caused that change.
    let blueprint1a = sim
        .blueprint_edit_latest("decommission sled", |builder| {
            builder.expunge_sled(decommissioned_sled_id).unwrap();
            builder.set_sled_decommissioned(decommissioned_sled_id).unwrap();
            Ok(())
        })
        .expect("decommissioned sled");

    sim.change_description("make sleds non-provisionable", |desc| {
        // Change the sled policy for the nonprovisionable sled.
        desc.sled_set_policy(
            nonprovisionable_sled_id,
            SledPolicy::InService {
                provision_policy: SledProvisionPolicy::NonProvisionable,
            },
        )
        .expect("set policy");

        // Expunge the expunged and decommissioned sleds.
        desc.sled_expunge(expunged_sled_id)
            .expect("expunged sled")
            .sled_expunge(decommissioned_sled_id)
            .expect("expunged sled");

        // Mark the updated state on the decommissioned sled.
        desc.sled_set_state(decommissioned_sled_id, SledState::Decommissioned)
            .expect("set state");

        // Change to a high number of target Nexus zones. The
        // number (9) is chosen such that:
        //
        // * we start with 5 sleds with 1 Nexus each
        // * we take two sleds out of service (one expunged, one
        //   decommissioned), so we're down to 3 in-service Nexuses: we need to
        //   add 6 to get to the new policy target of 9
        // * of the remaining 3 sleds, only 2 are eligible for provisioning
        // * each of those 2 sleds should get exactly 3 new Nexuses
        desc.set_target_nexus_zone_count(9);

        // Disable addition of zone types we're not checking for below.
        desc.set_target_internal_dns_zone_count(0);
        desc.set_target_crucible_pantry_zone_count(0);

        Ok(())
    })
    .expect("changed state");

    println!("1 -> 2: marked non-provisionable {nonprovisionable_sled_id}");
    println!("1 -> 2: expunged {expunged_sled_id}");
    println!("1 -> 2: decommissioned {decommissioned_sled_id}");

    let mut blueprint2 = sim.run_planner().expect("planning succeeded");
    normalize_blueprint_for_test(&sim, &mut blueprint2);

    assert_contents(
        "tests/output/planner_nonprovisionable_bp2.txt",
        &blueprint2.display().to_string(),
    );

    let summary = blueprint2.diff_since_blueprint(&blueprint1a);
    println!(
        "1 -> 2 (added additional Nexus zones, take 2 sleds out of service):"
    );
    println!("{}", summary.display());
    assert_contents(
        "tests/output/planner_nonprovisionable_1_2.txt",
        &summary.display().to_string(),
    );

    // The expunged and decommissioned sleds should have had all zones be
    // marked as expunged. (Not removed! Just marked as expunged.)
    //
    // Note that at this point we're neither removing zones from the
    // blueprint nor marking sleds as decommissioned -- we still need to do
    // cleanup, and we aren't performing garbage collection on zones or
    // sleds at the moment.

    assert_eq!(
        *summary.diff.external_networking_generation.after,
        summary.diff.external_networking_generation.before.next(),
    );

    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 3);
    assert_eq!(summary.diff.sleds.unchanged().count(), 2);

    assert_all_zones_expunged(&summary, expunged_sled_id, "expunged sled");

    // Only 2 of the 3 remaining sleds (not the non-provisionable sled)
    // should get additional Nexus zones. We expect a total of 6 new Nexus
    // zones, which should be split evenly between the two sleds, while the
    // non-provisionable sled should be unchanged.
    let remaining_modified_sleds = summary
        .diff
        .sleds
        .modified()
        .filter_map(|(&sled_id, sled)| {
            (sled_id != expunged_sled_id).then_some((sled_id, sled))
        })
        .collect::<BTreeMap<_, _>>();

    assert_eq!(remaining_modified_sleds.len(), 2);
    let mut total_new_nexus_zones = 0;
    for (sled_id, modified_sled) in remaining_modified_sleds {
        assert!(sled_id != nonprovisionable_sled_id);
        assert!(sled_id != expunged_sled_id);
        assert!(sled_id != decommissioned_sled_id);
        let zones_on_modified_sled = &modified_sled.diff_pair().zones;
        assert!(zones_on_modified_sled.removed.is_empty());
        let zones = &zones_on_modified_sled.added;
        for zone in zones {
            if ZoneKind::Nexus != zone.kind() {
                panic!("unexpectedly added a non-Nexus zone: {zone:?}");
            };
        }
        if zones.len() == 3 {
            total_new_nexus_zones += 3;
        } else {
            panic!(
                "unexpected number of zones added to {sled_id}: {}",
                zones.len()
            );
        }
    }
    assert_eq!(total_new_nexus_zones, 6);

    // ---

    // Also poke at some of the config by hand; we'll use this to test out
    // diff output. This isn't a real blueprint, just one that we're
    // creating to test diff output.
    //
    // Some of the things we're testing here:
    //
    // * modifying zones
    // * removing zones
    // * removing sleds
    // * for modified sleds' zone config generation, both a bump and the
    //   generation staying the same (the latter should produce a warning)
    let mut blueprint2a = Arc::clone(&blueprint2);
    let blueprint2a = Arc::make_mut(&mut blueprint2a);

    enum NextCrucibleMutate {
        Modify,
        Remove,
        Done,
    }
    let mut next = NextCrucibleMutate::Modify;

    // Leave the non-provisionable sled's generation alone.
    let zones = &mut blueprint2a
        .sleds
        .get_mut(&nonprovisionable_sled_id)
        .unwrap()
        .zones;

    zones.retain(|mut zone| {
        if let BlueprintZoneType::Nexus(blueprint_zone_type::Nexus {
            internal_address,
            ..
        }) = &mut zone.zone_type
        {
            // Change the internal address.
            let mut segments = internal_address.ip().segments();
            segments[0] = segments[0].wrapping_add(1);
            internal_address.set_ip(segments.into());
            true
        } else if let BlueprintZoneType::Crucible(_) = zone.zone_type {
            match next {
                NextCrucibleMutate::Modify => {
                    zone.disposition = BlueprintZoneDisposition::Expunged {
                        as_of_generation: SledConfigGeneration::new(),
                        ready_for_cleanup: false,
                    };
                    next = NextCrucibleMutate::Remove;
                    true
                }
                NextCrucibleMutate::Remove => {
                    next = NextCrucibleMutate::Done;
                    false
                }
                NextCrucibleMutate::Done => true,
            }
        } else if let BlueprintZoneType::InternalNtp(
            blueprint_zone_type::InternalNtp { address },
        ) = &mut zone.zone_type
        {
            // Change the underlay IP.
            let mut segments = address.ip().segments();
            segments[0] += 1;
            address.set_ip(segments.into());
            true
        } else {
            true
        }
    });

    let expunged_sled =
        &mut blueprint2a.sleds.get_mut(&expunged_sled_id).unwrap();
    expunged_sled.zones.clear();
    expunged_sled.sled_agent_generation =
        expunged_sled.sled_agent_generation.next();

    blueprint2a.sleds.remove(&decommissioned_sled_id);
    blueprint2a.external_dns_version = blueprint2a.external_dns_version.next();

    let diff = blueprint2a.diff_since_blueprint(&blueprint2);
    println!("2 -> 2a (manually modified zones):\n{}", diff.display());
    assert_contents(
        "tests/output/planner_nonprovisionable_2_2a.txt",
        &diff.display().to_string(),
    );
    assert_eq!(
        diff.after.external_networking_generation,
        diff.before.external_networking_generation,
    );

    // ---

    logctx.cleanup_successful();
}

#[track_caller]
fn assert_all_zones_expunged<'a>(
    summary: &BlueprintDiffSummary<'a>,
    expunged_sled_id: SledUuid,
    desc: &str,
) {
    assert!(
        summary.added_zones(&expunged_sled_id).is_none(),
        "for {desc}, no zones should have been added to blueprint"
    );

    // A zone disposition going to expunged *does not* mean that the
    // zone is actually removed, i.e. `zones_removed` is still 0. Any
    // zone removal will be part of some future garbage collection
    // process that isn't currently defined.

    assert!(
        summary.removed_zones(&expunged_sled_id).is_none(),
        "for {desc}, no zones should have been removed from blueprint"
    );

    // Run through all the common zones and ensure that all of them
    // have been marked expunged.
    let modified_sled = &summary
        .diff
        .sleds
        .get_modified(&expunged_sled_id)
        .unwrap()
        .diff_pair();
    assert_eq!(
        modified_sled.sled_agent_generation.before.next(),
        *modified_sled.sled_agent_generation.after,
        "for {desc}, generation should have been bumped"
    );

    for modified_zone in modified_sled.zones.modified_diff() {
        assert_eq!(
            *modified_zone.disposition.after,
            BlueprintZoneDisposition::Expunged {
                as_of_generation: *modified_sled.sled_agent_generation.after,
                ready_for_cleanup: true,
            },
            "for {desc}, zone {} should have been marked expunged",
            modified_zone.id.after
        );
    }
}

#[test]
fn planner_decommissions_sleds() {
    static TEST_NAME: &str = "planner_decommissions_sleds";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Expunge one of the sleds.
    let expunged_sled_id = blueprint1.sleds().next().expect("at least 1 sled");
    sim.change_description("expunge sled", |desc| {
        desc.sled_expunge(expunged_sled_id)?;
        Ok(())
    })
    .unwrap();

    let mut blueprint2 = sim.run_planner().expect("planning succeeded");
    normalize_blueprint_for_test(&sim, &mut blueprint2);

    assert_contents(
        "tests/output/planner_decommissions_sleds_bp2.txt",
        &blueprint2.display().to_string(),
    );
    let diff = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expunged {expunged_sled_id}):\n{}", diff.display());
    assert_contents(
        "tests/output/planner_decommissions_sleds_1_2.txt",
        &diff.display().to_string(),
    );

    // All the zones of the expunged sled should be expunged, and the sled
    // itself should be decommissioned.
    assert!(blueprint2.sleds[&expunged_sled_id].are_all_zones_expunged());
    assert_eq!(
        blueprint2.sleds[&expunged_sled_id].state,
        SledState::Decommissioned
    );
    assert_eq!(
        diff.after.external_networking_generation,
        diff.before.external_networking_generation.next(),
    );

    // Set the state of the expunged sled to decommissioned, and run the
    // planner again.
    sim.change_description("decommission sled", |desc| {
        desc.sled_set_state(expunged_sled_id, SledState::Decommissioned)?;
        Ok(())
    })
    .unwrap();

    // There should be no changes to the blueprint; we don't yet garbage
    // collect zones, so we should still have the sled's expunged zones
    // (even though the sled itself is no longer present in the list of
    // commissioned sleds).
    let blueprint3 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint3.diff_since_blueprint(&blueprint2);
    println!(
        "2 -> 3 (decommissioned {expunged_sled_id}):\n{}",
        summary.display()
    );
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 0);
    assert_eq!(summary.diff.sleds.unchanged().count(), blueprint1.sleds.len());

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    // Now remove the decommissioned sled from the input entirely. (This
    // should not happen in practice at the moment -- entries in the sled
    // table are kept forever -- but we need to test it.)
    //
    // Eventually, once zone and sled garbage collection is implemented,
    // we'll expect that the diff's `sleds.removed` will become
    // non-empty. At some point we may also want to remove entries from the
    // sled table, but that's a future concern that would come after
    // blueprint cleanup is implemented.
    sim.change_description("remove decommissioned sled", |desc| {
        desc.sled_remove(expunged_sled_id)?;
        Ok(())
    })
    .unwrap();

    let blueprint4 = sim.run_planner().expect("planning succeeded");
    let summary = blueprint4.diff_since_blueprint(&blueprint3);
    println!(
        "3 -> 4 (removed from input {expunged_sled_id}):\n{}",
        summary.display()
    );
    assert!(summary.diff.external_networking_generation.is_unchanged());
    assert_eq!(summary.diff.sleds.added.len(), 0);
    assert_eq!(summary.diff.sleds.removed.len(), 0);
    assert_eq!(summary.diff.sleds.modified().count(), 0);
    assert_eq!(summary.diff.sleds.unchanged().count(), blueprint1.sleds.len(),);

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_ensure_preserve_downgrade_option() {
    static TEST_NAME: &str = "planner_ensure_preserve_downgrade_option";
    let logctx = test_setup_log(TEST_NAME);

    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let bp1 = sim.assert_latest_blueprint_is_blippy_clean();
    assert!(bp1.cockroachdb_fingerprint.is_empty());
    assert_eq!(
        bp1.cockroachdb_setting_preserve_downgrade,
        CockroachDbPreserveDowngrade::DoNotModify
    );

    // If `preserve_downgrade_option` is unset and the current cluster
    // version matches `POLICY`, we ensure it is set.
    sim.change_description("change crdb settings", |desc| {
        desc.set_cockroachdb_settings(CockroachDbSettings {
            state_fingerprint: "bp2".to_owned(),
            version: CockroachDbClusterVersion::POLICY.to_string(),
            preserve_downgrade: String::new(),
        });
        Ok(())
    })
    .unwrap();

    let bp2 = sim.run_planner().expect("planning succeeded");
    assert_eq!(bp2.cockroachdb_fingerprint, "bp2");
    assert_eq!(
        bp2.cockroachdb_setting_preserve_downgrade,
        CockroachDbClusterVersion::POLICY.into()
    );

    // If `preserve_downgrade_option` is unset and the current cluster
    // version is known to us and _newer_ than `POLICY`, we still ensure
    // it is set. (During a "tock" release, `POLICY == NEWLY_INITIALIZED`
    // and this won't be materially different than the above test, but it
    // shouldn't need to change when moving to a "tick" release.)
    sim.change_description("change crdb settings", |desc| {
        desc.set_cockroachdb_settings(CockroachDbSettings {
            state_fingerprint: "bp3".to_owned(),
            version: CockroachDbClusterVersion::NEWLY_INITIALIZED.to_string(),
            preserve_downgrade: String::new(),
        });
        Ok(())
    })
    .unwrap();

    let bp3 = sim.run_planner().expect("planning succeeded");
    assert_eq!(bp3.cockroachdb_fingerprint, "bp3");
    assert_eq!(
        bp3.cockroachdb_setting_preserve_downgrade,
        CockroachDbClusterVersion::NEWLY_INITIALIZED.into()
    );

    // When we run the planner again after setting the setting, the inputs
    // will change; we should still be ensuring the setting.
    sim.change_description("change crdb settings", |desc| {
        desc.set_cockroachdb_settings(CockroachDbSettings {
            state_fingerprint: "bp4".to_owned(),
            version: CockroachDbClusterVersion::NEWLY_INITIALIZED.to_string(),
            preserve_downgrade: CockroachDbClusterVersion::NEWLY_INITIALIZED
                .to_string(),
        });
        Ok(())
    })
    .unwrap();

    let bp4 = sim.run_planner().expect("planning succeeded");
    assert_eq!(bp4.cockroachdb_fingerprint, "bp4");
    assert_eq!(
        bp4.cockroachdb_setting_preserve_downgrade,
        CockroachDbClusterVersion::NEWLY_INITIALIZED.into()
    );

    // When `version` isn't recognized, do nothing regardless of the value
    // of `preserve_downgrade`.
    for preserve_downgrade in [
        String::new(),
        CockroachDbClusterVersion::NEWLY_INITIALIZED.to_string(),
        "definitely not a real cluster version".to_owned(),
    ] {
        sim.change_description("change crdb settings", |desc| {
            desc.set_cockroachdb_settings(CockroachDbSettings {
                state_fingerprint: "bp5".to_owned(),
                version: "definitely not a real cluster version".to_owned(),
                preserve_downgrade: preserve_downgrade.clone(),
            });
            Ok(())
        })
        .unwrap();

        let bp5 = sim.run_planner().expect("planning succeeded");
        assert_eq!(bp5.cockroachdb_fingerprint, "bp5");
        assert_eq!(
            bp5.cockroachdb_setting_preserve_downgrade,
            CockroachDbPreserveDowngrade::DoNotModify
        );
    }

    logctx.cleanup_successful();
}

// Verifies that the operator status reports "at rest" when the only thing in
// the planning report is the (generally expected)
// `cluster.preserve_downgrade_option` CockroachDB setting.
#[test]
fn test_operator_status_at_rest_with_cockroachdb_settings() {
    static TEST_NAME: &str =
        "planner_operator_status_at_rest_with_cockroachdb_settings";
    let logctx = test_setup_log(TEST_NAME);

    // Start with a system that has a target release, so that the planner is
    // not waiting on MUPdate resolution.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");

    // Report the CockroachDB settings that a settled real system would
    // report.
    let policy_version = CockroachDbClusterVersion::POLICY;
    sim.change_description("set crdb settings", |desc| {
        desc.set_cockroachdb_settings(CockroachDbSettings {
            state_fingerprint: "fingerprint".to_owned(),
            version: policy_version.to_string(),
            preserve_downgrade: policy_version.to_string(),
        });
        Ok(())
    })
    .unwrap();

    // The first planning run records the setting in the blueprint.
    let blueprint = sim.run_planner().expect("planning succeeded");
    assert_eq!(
        blueprint.cockroachdb_setting_preserve_downgrade,
        policy_version.into()
    );

    // After that, the planner has nothing to do.  Its report still says that
    // it will ensure the CockroachDB setting, but the operator status should
    // say that the system is at rest.
    let blueprint = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );
    let BlueprintSource::Planner(report) = &blueprint.source else {
        panic!("expected a blueprint from the planner: {:?}", blueprint.source);
    };
    assert_eq!(
        report.cockroachdb_settings.preserve_downgrade,
        policy_version.into()
    );
    assert_eq!(
        report.operator_status(QuiesceInfo::Unknown),
        OperatorStatus::AtRest,
        "planning report:\n{report}",
    );

    logctx.cleanup_successful();
}

#[test]
fn test_crucible_pantry() {
    static TEST_NAME: &str = "test_crucible_pantry";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // We should start with CRUCIBLE_PANTRY_REDUNDANCY pantries spread out
    // to at most 1 per sled. Find one of the sleds running one.
    let pantry_sleds = blueprint1
        .in_service_zones()
        .filter_map(|(sled_id, zone)| {
            zone.zone_type.is_crucible_pantry().then_some(sled_id)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        pantry_sleds.len(),
        CRUCIBLE_PANTRY_REDUNDANCY,
        "expected {CRUCIBLE_PANTRY_REDUNDANCY} pantries, but found {}",
        pantry_sleds.len(),
    );

    // Expunge one of the pantry-hosting sleds and re-plan. The planner should immediately replace the zone with one on another
    // (non-expunged) sled.
    let expunged_sled_id = pantry_sleds[0];
    sim.sled_expunge("expunge first pantry sled", expunged_sled_id).unwrap();
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    let diff = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expunged sled):\n{}", diff.display());
    assert_eq!(
        blueprint2
            .in_service_zones()
            .filter(|(sled_id, zone)| *sled_id != expunged_sled_id
                && zone.zone_type.is_crucible_pantry())
            .count(),
        CRUCIBLE_PANTRY_REDUNDANCY,
        "can't find replacement pantry zone"
    );

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Check that the planner can replace a single-node ClickHouse zone.
/// This is completely distinct from (and much simpler than) the replicated
/// (multi-node) case.
#[test]
fn test_single_node_clickhouse() {
    static TEST_NAME: &str = "test_single_node_clickhouse";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system as a starting point.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // We should start with one ClickHouse zone. Find out which sled it's on.
    let clickhouse_sleds = blueprint1
        .in_service_zones()
        .filter_map(|(sled, zone)| {
            zone.zone_type.is_clickhouse().then(|| Some(sled))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        clickhouse_sleds.len(),
        1,
        "can't find ClickHouse zone in initial blueprint"
    );
    let clickhouse_sled = clickhouse_sleds[0].expect("missing sled id");

    // Expunge the sled hosting ClickHouse and re-plan. The planner should
    // immediately replace the zone with one on another (non-expunged) sled.
    sim.sled_expunge("expunge clickhouse sled", clickhouse_sled).unwrap();
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    let diff = blueprint2.diff_since_blueprint(&blueprint1);
    println!("1 -> 2 (expunged sled):\n{}", diff.display());
    assert_eq!(
        blueprint2
            .in_service_zones()
            .filter(|(sled, zone)| *sled != clickhouse_sled
                && zone.zone_type.is_clickhouse())
            .count(),
        1,
        "can't find replacement ClickHouse zone"
    );

    // Test a no-op planning iteration.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Deploy all keeper nodes server nodes at once for a new cluster.
/// Then add keeper nodes 1 at a time.
#[test]
fn test_plan_deploy_all_clickhouse_cluster_nodes() {
    static TEST_NAME: &str = "planner_deploy_all_keeper_nodes";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // We shouldn't have a clickhouse cluster config, as we don't have a
    // clickhouse policy set yet
    assert!(blueprint1.clickhouse_cluster_config.is_none());
    let target_keepers = 3;
    let target_servers = 2;

    // Enable clickhouse clusters via policy
    sim.set_clickhouse_policy(
        "enable clustered",
        clickhouse_policy(ClickhouseMode::Both {
            target_servers,
            target_keepers,
        }),
    );

    let blueprint2 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint2.diff_since_blueprint(&blueprint1);
    assert_contents(
        "tests/output/planner_deploy_all_keeper_nodes_1_2.txt",
        &diff.display().to_string(),
    );

    // We should see zones for 3 clickhouse keepers, and 2 servers created
    let active_zones: Vec<_> =
        blueprint2.in_service_zones().map(|(_, z)| z.clone()).collect();

    let keeper_zone_ids: BTreeSet<_> = active_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_keeper())
        .map(|z| z.id)
        .collect();
    let server_zone_ids: BTreeSet<_> = active_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_server())
        .map(|z| z.id)
        .collect();

    assert_eq!(keeper_zone_ids.len(), target_keepers as usize);
    assert_eq!(server_zone_ids.len(), target_servers as usize);

    // We should be attempting to allocate all servers and keepers since
    // this the initial configuration
    {
        let clickhouse_cluster_config =
            blueprint2.clickhouse_cluster_config.as_ref().unwrap();
        assert_eq!(clickhouse_cluster_config.generation, 2.into());
        assert_eq!(
            clickhouse_cluster_config.max_used_keeper_id,
            (u64::from(target_keepers)).into()
        );
        assert_eq!(
            clickhouse_cluster_config.max_used_server_id,
            (u64::from(target_servers)).into()
        );
        assert_eq!(
            clickhouse_cluster_config.keepers.len(),
            target_keepers as usize
        );
        assert_eq!(
            clickhouse_cluster_config.servers.len(),
            target_servers as usize
        );

        // Ensure that the added keepers are in server zones
        for zone_id in clickhouse_cluster_config.keepers.keys() {
            assert!(keeper_zone_ids.contains(zone_id));
        }

        // Ensure that the added servers are in server zones
        for zone_id in clickhouse_cluster_config.servers.keys() {
            assert!(server_zone_ids.contains(zone_id));
        }
    }

    // Planning again without changing inventory should result in the same
    // state
    let blueprint3 = sim.run_planner().expect("planning succeeded");

    assert_eq!(
        blueprint2.clickhouse_cluster_config,
        blueprint3.clickhouse_cluster_config
    );

    // Updating the inventory to reflect the keepers
    // should result in the same state, except for the
    // `highest_seen_keeper_leader_committed_log_index`
    let (_, keeper_id) = blueprint3
        .clickhouse_cluster_config
        .as_ref()
        .unwrap()
        .keepers
        .first_key_value()
        .unwrap();
    let membership = ClickhouseKeeperClusterMembership {
        queried_keeper: *keeper_id,
        leader_committed_log_index: 1,
        raft_config: blueprint3
            .clickhouse_cluster_config
            .as_ref()
            .unwrap()
            .keepers
            .values()
            .cloned()
            .collect(),
    };
    sim.generate_inventory_customized("add membership", |builder| {
        builder.found_clickhouse_keeper_cluster_membership(membership);
        Ok(())
    })
    .unwrap();

    let blueprint4 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint4.diff_since_blueprint(&blueprint3);
    assert_contents(
        "tests/output/planner_deploy_all_keeper_nodes_3_4.txt",
        &diff.display().to_string(),
    );

    let bp3_config = blueprint3.clickhouse_cluster_config.as_ref().unwrap();
    let bp4_config = blueprint4.clickhouse_cluster_config.as_ref().unwrap();
    assert_eq!(bp4_config.generation, bp3_config.generation);
    assert_eq!(bp4_config.max_used_keeper_id, bp3_config.max_used_keeper_id);
    assert_eq!(bp4_config.max_used_server_id, bp3_config.max_used_server_id);
    assert_eq!(bp4_config.keepers, bp3_config.keepers);
    assert_eq!(bp4_config.servers, bp3_config.servers);
    // The blueprint shouldn't update solely because the log index changed
    assert_eq!(bp4_config.highest_seen_keeper_leader_committed_log_index, 0);

    // Let's bump the clickhouse target to 5 via policy so that we can add
    // more nodes one at a time. Initial configuration deploys all nodes,
    // but reconfigurations may only add or remove one node at a time.
    // Enable clickhouse clusters via policy
    let target_keepers = 5;
    sim.set_clickhouse_policy(
        "enable clickhouse cluster",
        clickhouse_policy(ClickhouseMode::Both {
            target_servers,
            target_keepers,
        }),
    );
    let blueprint5 = sim.run_planner().expect("planning succeeded");

    let diff = blueprint5.diff_since_blueprint(&blueprint4);
    assert_contents(
        "tests/output/planner_deploy_all_keeper_nodes_4_5.txt",
        &diff.display().to_string(),
    );

    let active_zones: Vec<_> =
        blueprint5.in_service_zones().map(|(_, z)| z.clone()).collect();

    let new_keeper_zone_ids: BTreeSet<_> = active_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_keeper())
        .map(|z| z.id)
        .collect();

    // We should have allocated 2 new keeper zones
    assert_eq!(new_keeper_zone_ids.len(), target_keepers as usize);
    assert!(keeper_zone_ids.is_subset(&new_keeper_zone_ids));

    // We should be trying to provision one new keeper for a keeper zone
    let bp4_config = blueprint4.clickhouse_cluster_config.as_ref().unwrap();
    let bp5_config = blueprint5.clickhouse_cluster_config.as_ref().unwrap();
    assert_eq!(bp5_config.generation, bp4_config.generation.next());
    assert_eq!(
        bp5_config.max_used_keeper_id,
        bp4_config.max_used_keeper_id + 1.into()
    );
    assert_eq!(
        bp5_config.keepers.len(),
        bp5_config.max_used_keeper_id.0 as usize
    );

    // Planning again without updating inventory results in the same
    // `ClickhouseClusterConfig`
    let blueprint6 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint6.diff_since_blueprint(&blueprint5);
    assert_contents(
        "tests/output/planner_deploy_all_keeper_nodes_5_6.txt",
        &diff.display().to_string(),
    );

    let bp6_config = blueprint6.clickhouse_cluster_config.as_ref().unwrap();
    assert_eq!(bp5_config, bp6_config);

    // Updating the inventory to include the 4th node should add another
    // keeper node
    let membership = ClickhouseKeeperClusterMembership {
        queried_keeper: *keeper_id,
        leader_committed_log_index: 2,
        raft_config: blueprint6
            .clickhouse_cluster_config
            .as_ref()
            .unwrap()
            .keepers
            .values()
            .cloned()
            .collect(),
    };
    sim.generate_inventory_customized("add membership", |builder| {
        builder.found_clickhouse_keeper_cluster_membership(membership);
        Ok(())
    })
    .unwrap();

    let blueprint7 = sim.run_planner().expect("planning succeeded");
    let bp7_config = blueprint7.clickhouse_cluster_config.as_ref().unwrap();
    assert_eq!(bp7_config.generation, bp6_config.generation.next());
    assert_eq!(
        bp7_config.max_used_keeper_id,
        bp6_config.max_used_keeper_id + 1.into()
    );
    assert_eq!(
        bp7_config.keepers.len(),
        bp7_config.max_used_keeper_id.0 as usize
    );
    assert_eq!(bp7_config.keepers.len(), target_keepers as usize);
    assert_eq!(bp7_config.highest_seen_keeper_leader_committed_log_index, 2);

    // Updating the inventory to reflect the newest keeper node should not
    // increase the cluster size since we have reached the target.
    let membership = ClickhouseKeeperClusterMembership {
        queried_keeper: *keeper_id,
        leader_committed_log_index: 3,
        raft_config: blueprint7
            .clickhouse_cluster_config
            .as_ref()
            .unwrap()
            .keepers
            .values()
            .cloned()
            .collect(),
    };
    sim.generate_inventory_customized("add membership", |builder| {
        builder.found_clickhouse_keeper_cluster_membership(membership);
        Ok(())
    })
    .unwrap();

    let blueprint8 = sim.run_planner().expect("planning succeeded");
    let bp8_config = blueprint8.clickhouse_cluster_config.as_ref().unwrap();
    assert_eq!(bp8_config.generation, bp7_config.generation);
    assert_eq!(bp8_config.max_used_keeper_id, bp7_config.max_used_keeper_id);
    assert_eq!(bp8_config.keepers, bp7_config.keepers);
    assert_eq!(bp7_config.keepers.len(), target_keepers as usize);
    // The blueprint should not change solely due to the log index in inventory
    // changing
    assert_eq!(bp8_config.highest_seen_keeper_leader_committed_log_index, 2);

    logctx.cleanup_successful();
}

// Start with an existing clickhouse cluster and expunge a keeper. This
// models what will happen after an RSS deployment with clickhouse policy
// enabled or an existing system already running a clickhouse cluster.
#[test]
fn test_expunge_clickhouse_clusters() {
    static TEST_NAME: &str = "planner_expunge_clickhouse_clusters";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded example system");

    let target_keepers = 3;
    let target_servers = 2;

    // Enable clickhouse clusters via policy
    sim.set_clickhouse_policy(
        "enable clickhouse cluster",
        clickhouse_policy(ClickhouseMode::Both {
            target_servers,
            target_keepers,
        }),
    );

    // Create a new blueprint to deploy all our clickhouse zones
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    // We should see zones for 3 clickhouse keepers, and 2 servers created
    let active_zones: Vec<_> =
        blueprint2.in_service_zones().map(|(_, z)| z.clone()).collect();

    let keeper_zone_ids: BTreeSet<_> = active_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_keeper())
        .map(|z| z.id)
        .collect();
    let server_zone_ids: BTreeSet<_> = active_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_server())
        .map(|z| z.id)
        .collect();

    assert_eq!(keeper_zone_ids.len(), target_keepers as usize);
    assert_eq!(server_zone_ids.len(), target_servers as usize);

    // Directly manipulate the blueprint and inventory so that the
    // clickhouse clusters are stable
    let blueprint2a = sim
        .blueprint_edit_latest_raw("stable cluster", |blueprint2| {
            let config = blueprint2.clickhouse_cluster_config.as_mut().unwrap();
            config.max_used_keeper_id = (u64::from(target_keepers)).into();
            config.keepers = keeper_zone_ids
                .iter()
                .enumerate()
                .map(|(i, zone_id)| (*zone_id, KeeperId(i as u64)))
                .collect();
            config.highest_seen_keeper_leader_committed_log_index = 1;
            Ok(())
        })
        .unwrap();

    let raft_config: BTreeSet<_> = blueprint2a
        .clickhouse_cluster_config
        .as_ref()
        .unwrap()
        .keepers
        .values()
        .cloned()
        .collect();

    sim.change_description("adjust membership", |desc| {
        for keeper_id in blueprint2a
            .clickhouse_cluster_config
            .as_ref()
            .unwrap()
            .keepers
            .values()
        {
            desc.add_clickhouse_keeper_cluster_membership(
                ClickhouseKeeperClusterMembership {
                    queried_keeper: *keeper_id,
                    leader_committed_log_index: 1,
                    raft_config: raft_config.clone(),
                },
            );
        }
        Ok(())
    })
    .unwrap();
    sim.generate_inventory("inventory with new cluster membership").unwrap();

    let blueprint3 = sim.run_planner().expect("planning succeeded");

    assert_eq!(
        blueprint2a.clickhouse_cluster_config,
        blueprint3.clickhouse_cluster_config
    );

    // Find the sled containing one of the keeper zones and expunge it
    let (sled_id, bp_zone_config) = blueprint3
        .in_service_zones()
        .find(|(_, z)| z.zone_type.is_clickhouse_keeper())
        .unwrap();

    // What's the keeper id for this expunged zone?
    let expunged_keeper_id = blueprint3
        .clickhouse_cluster_config
        .as_ref()
        .unwrap()
        .keepers
        .get(&bp_zone_config.id)
        .unwrap();

    // Expunge a keeper zone
    sim.change_description("expunge keeper zone", |desc| {
        desc.sled_expunge(sled_id)?;
        Ok(())
    })
    .unwrap();

    let blueprint4 = sim.run_planner().expect("planning succeeded");
    let diff = blueprint4.diff_since_blueprint(&blueprint3);
    assert_contents(
        "tests/output/planner_expunge_clickhouse_clusters_3_4.txt",
        &diff.display().to_string(),
    );

    // The planner should expunge a zone based on the sled being expunged. Since
    // this is a clickhouse keeper zone, the clickhouse keeper configuration
    // should change to reflect this.
    let old_config = blueprint3.clickhouse_cluster_config.as_ref().unwrap();
    let config = blueprint4.clickhouse_cluster_config.as_ref().unwrap();
    assert_eq!(config.generation, old_config.generation.next());
    assert!(!config.keepers.contains_key(&bp_zone_config.id));
    // We've only removed one keeper from our desired state
    assert_eq!(config.keepers.len() + 1, old_config.keepers.len());
    // We haven't allocated any new keepers
    assert_eq!(config.max_used_keeper_id, old_config.max_used_keeper_id);

    // Planning again will not change the keeper state because we haven't
    // updated the inventory
    let blueprint5 = sim.run_planner().expect("planning succeeded");

    assert_eq!(
        blueprint4.clickhouse_cluster_config,
        blueprint5.clickhouse_cluster_config
    );

    // Updating the inventory to reflect the removed keeper results in a new one
    // being added
    sim.inventory_edit_latest_raw("adjust membership", |collection| {
        println!("{:?}", collection.clickhouse_keeper_cluster_membership);
        println!("xxx {expunged_keeper_id}");
        // Remove the keeper for the expunged zone
        collection
            .clickhouse_keeper_cluster_membership
            .retain(|m| m.queried_keeper != *expunged_keeper_id);

        // Update the inventory on at least one of the remaining nodes.
        let mut existing = collection
            .clickhouse_keeper_cluster_membership
            .pop_first()
            .unwrap();
        existing.leader_committed_log_index = 3;
        existing.raft_config = config.keepers.values().cloned().collect();
        collection.clickhouse_keeper_cluster_membership.insert(existing);

        Ok(())
    })
    .unwrap();

    let blueprint6 = sim.run_planner().expect("planning succeeded");

    let diff = blueprint6.diff_since_blueprint(&blueprint5);
    assert_contents(
        "tests/output/planner_expunge_clickhouse_clusters_5_6.txt",
        &diff.display().to_string(),
    );

    let old_config = blueprint5.clickhouse_cluster_config.as_ref().unwrap();
    let config = blueprint6.clickhouse_cluster_config.as_ref().unwrap();

    // Our generation has changed to reflect the added keeper
    assert_eq!(config.generation, old_config.generation.next());
    assert!(!config.keepers.contains_key(&bp_zone_config.id));
    // We've only added one keeper from our desired state
    // This brings us back up to our target count
    assert_eq!(config.keepers.len(), old_config.keepers.len() + 1);
    assert_eq!(config.keepers.len(), target_keepers as usize);
    // We've allocated one new keeper
    assert_eq!(
        config.max_used_keeper_id,
        old_config.max_used_keeper_id + 1.into()
    );

    logctx.cleanup_successful();
}

#[test]
fn test_expunge_clickhouse_zones_after_policy_is_changed() {
    static TEST_NAME: &str =
        "planner_expunge_clickhouse_zones_after_policy_is_changed";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded example system");

    let target_keepers = 3;
    let target_servers = 2;

    // Enable clickhouse clusters via policy
    sim.set_clickhouse_policy(
        "enable clickhouse cluster",
        clickhouse_policy(ClickhouseMode::Both {
            target_servers,
            target_keepers,
        }),
    );

    // Create a new blueprint to deploy all our clickhouse zones
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    // We should see zones for 3 clickhouse keepers, and 2 servers created
    let active_zones: Vec<_> =
        blueprint2.in_service_zones().map(|(_, z)| z.clone()).collect();

    let keeper_zone_ids: BTreeSet<_> = active_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_keeper())
        .map(|z| z.id)
        .collect();
    let server_zone_ids: BTreeSet<_> = active_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_server())
        .map(|z| z.id)
        .collect();

    assert_eq!(keeper_zone_ids.len(), target_keepers as usize);
    assert_eq!(server_zone_ids.len(), target_servers as usize);

    // Disable clickhouse single node via policy, and ensure the zone goes
    // away. First ensure we have one.
    assert_eq!(
        1,
        active_zones.iter().filter(|z| z.zone_type.is_clickhouse()).count()
    );
    sim.set_clickhouse_policy(
        "disable single-node",
        clickhouse_policy(ClickhouseMode::ClusterOnly {
            target_servers,
            target_keepers,
        }),
    );
    let blueprint3 = sim.run_planner().expect("planning succeeded");

    // We should have expunged our single-node clickhouse zone, but it won't be
    // `ready_for_cleanup` yet.
    let expunged_zones: Vec<_> = blueprint3
        .expunged_zones(
            ZoneRunningStatus::MaybeRunning,
            BlueprintExpungedZoneAccessReason::Test,
        )
        .map(|(_, z)| z.clone())
        .collect();

    assert_eq!(1, expunged_zones.len());
    assert!(expunged_zones.first().unwrap().zone_type.is_clickhouse());

    // Disable clickhouse clusters via policy and restart single node
    sim.set_clickhouse_policy(
        "re-enable single-node",
        clickhouse_policy(ClickhouseMode::SingleNodeOnly),
    );
    let blueprint4 = sim.run_planner().expect("planning succeeded");

    let diff = blueprint4.diff_since_blueprint(&blueprint3);
    assert_contents(
        "tests/output/planner_expunge_clickhouse_zones_after_policy_is_changed_3_4.txt",
        &diff.display().to_string(),
    );

    // All our clickhouse keeper and server zones that we created when we
    // enabled our clickhouse policy should be expunged when we disable it.
    let expunged_zones: Vec<_> = blueprint4
        .expunged_zones(
            ZoneRunningStatus::MaybeRunning,
            BlueprintExpungedZoneAccessReason::Test,
        )
        .map(|(_, z)| z.clone())
        .collect();

    let expunged_keeper_zone_ids: BTreeSet<_> = expunged_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_keeper())
        .map(|z| z.id)
        .collect();
    let expunged_server_zone_ids: BTreeSet<_> = expunged_zones
        .iter()
        .filter(|z| z.zone_type.is_clickhouse_server())
        .map(|z| z.id)
        .collect();

    assert_eq!(keeper_zone_ids, expunged_keeper_zone_ids);
    assert_eq!(server_zone_ids, expunged_server_zone_ids);

    // We should have a new single-node clickhouse zone
    assert_eq!(
        1,
        blueprint4
            .in_service_zones()
            .filter(|(_, z)| z.zone_type.is_clickhouse())
            .count()
    );

    logctx.cleanup_successful();
}

#[test]
fn test_zones_marked_ready_for_cleanup_based_on_inventory() {
    static TEST_NAME: &str =
        "planner_zones_marked_ready_for_cleanup_based_on_inventory";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    //
    // Don't start internal DNS zones (not part of this test, and causes noise).
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.internal_dns_count(0))
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Find a Nexus zone we'll use for our test.
    let (sled_id, nexus_config) = blueprint1
        .sleds
        .iter()
        .find_map(|(sled_id, sled_config)| {
            let nexus =
                sled_config.zones.iter().find(|z| z.zone_type.is_nexus())?;
            Some((*sled_id, nexus.clone()))
        })
        .expect("found a Nexus zone");

    // Expunge the disk used by the Nexus zone.
    sim.change_description("expunge Nexus's disk", |desc| {
        desc.get_sled_mut(sled_id)
            .unwrap()
            .resources_mut()
            .zpools
            .get_mut(&nexus_config.filesystem_pool.id())
            .unwrap()
            .policy = PhysicalDiskPolicy::Expunged;
        Ok(())
    })
    .unwrap();

    // Run the planner. It should expunge all zones on the disk we just
    // expunged, including our Nexus zone, but not mark them as ready for
    // cleanup yet.
    let pre_blueprint2 = sim.run_planner().expect("planning succeeded");

    // Expunging Nexus does change the external networking config.
    assert_eq!(
        pre_blueprint2.external_networking_generation,
        blueprint1.external_networking_generation.next(),
    );

    // Mark the disk we expected as "ready for cleanup"; this isn't what
    // we're testing, and failing to do this will interfere with some of the
    // checks we do below.
    let blueprint2 = sim
        .blueprint_edit_latest_raw(
            "manually mark disk ready for cleanup",
            |bp| {
                for mut disk in
                    bp.sleds.get_mut(&sled_id).unwrap().disks.iter_mut()
                {
                    match disk.disposition {
                        BlueprintPhysicalDiskDisposition::InService => (),
                        BlueprintPhysicalDiskDisposition::Expunged {
                            as_of_generation,
                            ..
                        } => {
                            disk.disposition =
                                BlueprintPhysicalDiskDisposition::Expunged {
                                    as_of_generation,
                                    ready_for_cleanup: true,
                                };
                        }
                    }
                }
                Ok(())
            },
        )
        .unwrap();

    // Helper to extract the Nexus zone's disposition in a blueprint.
    let get_nexus_disposition = |bp: &Blueprint| {
        bp.sleds.get(&sled_id).unwrap().zones.iter().find_map(|z| {
            if z.id == nexus_config.id { Some(z.disposition) } else { None }
        })
    };

    // This sled's config generation should have been bumped...
    let bp2_config = blueprint2.sleds.get(&sled_id).unwrap().clone();
    let bp2_sled_config = bp2_config.clone().into_in_service_sled_config();
    assert_eq!(
        blueprint1.sleds.get(&sled_id).unwrap().sled_agent_generation.next(),
        bp2_sled_config.generation
    );
    // ... and the Nexus should should have the disposition we expect.
    assert_eq!(
        get_nexus_disposition(&blueprint2),
        Some(BlueprintZoneDisposition::Expunged {
            as_of_generation: bp2_sled_config.generation,
            ready_for_cleanup: false,
        })
    );

    // Running the planner again should make no changes until the inventory
    // reports that the zone is not running and that the sled has reconciled
    // a new-enough generation. Try these variants:
    //
    // * same inventory as above (expect no changes)
    // * new config is ledgered but not reconciled (expect no changes)
    // * new config is reconciled, but zone is in an error state (expect
    //   no changes)
    eprintln!("planning with no inventory change...");
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    eprintln!("planning with config ledgered but not reconciled...");
    sim.inventory_edit_latest_raw("ledger sled config", |collection| {
        collection.sled_agents.get_mut(sled_id).unwrap().ledgered_sled_config =
            Some(bp2_sled_config.clone());
        Ok(())
    })
    .unwrap();
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    eprintln!("planning with config ledgered but zones failed to shut down...");
    sim.inventory_edit_latest_raw("ledger sled config", |collection| {
        collection.sled_agents.get_mut(sled_id).unwrap().ledgered_sled_config =
            Some(bp2_sled_config.clone());
        let mut reconciliation =
            ConfigReconcilerInventory::debug_assume_success(
                bp2_sled_config.clone(),
            );
        // For all the zones that are in bp2_config but not
        // bp2_sled_config (i.e., zones that should have been shut
        // down), insert an error result in the reconciliation.
        for zone in &bp2_config.zones {
            reconciliation.zones.entry(zone.id).or_insert_with(|| {
                ConfigReconcilerInventoryResult::Err {
                    message: "failed to shut down".to_string(),
                }
            });
        }
        collection.sled_agents.get_mut(sled_id).unwrap().last_reconciliation =
            Some(reconciliation);
        Ok(())
    })
    .unwrap();
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    // Now make both changes to the inventory.
    sim.inventory_edit_latest_raw("ledger sled config", |collection| {
        let mut config = collection.sled_agents.get_mut(sled_id).unwrap();
        config.ledgered_sled_config = Some(bp2_sled_config.clone());
        config.last_reconciliation =
            Some(ConfigReconcilerInventory::debug_assume_success(
                bp2_sled_config.clone(),
            ));
        Ok(())
    })
    .unwrap();

    // Run the planner. It mark our Nexus zone as ready for cleanup now that
    // the inventory conditions are satisfied.
    let blueprint3 = sim.run_planner().expect("planning succeeded");

    assert_eq!(
        get_nexus_disposition(&blueprint3),
        Some(BlueprintZoneDisposition::Expunged {
            as_of_generation: bp2_sled_config.generation,
            ready_for_cleanup: true,
        })
    );

    // ready_for_cleanup changes should not bump the config generation,
    // since it doesn't affect what's sent to sled-agent.
    assert_eq!(
        blueprint3.sleds.get(&sled_id).unwrap().sled_agent_generation,
        bp2_sled_config.generation
    );
    // Marking a zone as "ready for cleanup" does not change the external
    // networking configuration.
    assert_eq!(
        blueprint3.external_networking_generation,
        blueprint2.external_networking_generation,
    );

    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_internal_dns_zone_replaced_after_marked_for_cleanup() {
    static TEST_NAME: &str =
        "planner_internal_dns_zone_replaced_after_marked_for_cleanup";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example().expect("loaded default example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Find a internal DNS zone we'll use for our test.
    let (sled_id, internal_dns_config) = blueprint1
        .sleds
        .iter()
        .find_map(|(sled_id, sled_config)| {
            let config = sled_config
                .zones
                .iter()
                .find(|z| z.zone_type.is_internal_dns())?;
            Some((*sled_id, config.clone()))
        })
        .expect("found an Internal DNS zone");

    // Expunge the disk used by the internal DNS zone.
    sim.change_description("expunge Nexus's disk", |desc| {
        desc.get_sled_mut(sled_id)
            .unwrap()
            .resources_mut()
            .zpools
            .get_mut(&internal_dns_config.filesystem_pool.id())
            .unwrap()
            .policy = PhysicalDiskPolicy::Expunged;
        Ok(())
    })
    .unwrap();

    // Run the planner. It should expunge all zones on the disk we just
    // expunged, including our DNS zone, but not mark them as ready for
    // cleanup yet.
    let blueprint2 = sim.run_planner().expect("planning succeeded");

    // Helper to extract the DNS zone's disposition in a blueprint.
    let get_dns_disposition = |bp: &Blueprint| {
        bp.sleds.get(&sled_id).unwrap().zones.iter().find_map(|z| {
            if z.id == internal_dns_config.id {
                Some(z.disposition)
            } else {
                None
            }
        })
    };

    // This sled's config generation should have been bumped...
    let bp2_config = blueprint2
        .sleds
        .get(&sled_id)
        .unwrap()
        .clone()
        .into_in_service_sled_config();
    assert_eq!(
        blueprint1.sleds.get(&sled_id).unwrap().sled_agent_generation.next(),
        bp2_config.generation
    );
    // ... and the DNS zone should should have the disposition we expect.
    assert_eq!(
        get_dns_disposition(&blueprint2),
        Some(BlueprintZoneDisposition::Expunged {
            as_of_generation: bp2_config.generation,
            ready_for_cleanup: false,
        })
    );

    // Running the planner again should make no changes until the inventory
    // reports that the zone is not running and that the sled has seen a
    // new-enough generation.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    // Make the inventory changes necessary for cleanup to proceed.
    sim_update_collection_from_blueprint(&mut sim, &blueprint2);

    // Run the planner. It should mark our internal DNS zone as ready for
    // cleanup now that the inventory conditions are satisfied, and also
    // place a new internal DNS zone now that the original subnet is free to
    // reuse.
    let blueprint3 = sim.run_planner().expect("planning succeeded");

    assert_eq!(
        get_dns_disposition(&blueprint3),
        Some(BlueprintZoneDisposition::Expunged {
            as_of_generation: bp2_config.generation,
            ready_for_cleanup: true,
        })
    );

    let summary = blueprint3.diff_since_blueprint(&blueprint2);
    eprintln!("{}", summary.display());

    let mut added_count = 0;
    for sled_cfg in summary.diff.sleds.modified_values_diff() {
        added_count += sled_cfg.zones.added.len();
        for z in &sled_cfg.zones.added {
            match &z.zone_type {
                BlueprintZoneType::InternalDns(internal_dns) => {
                    let BlueprintZoneType::InternalDns(InternalDns {
                        dns_address: orig_dns_address,
                        ..
                    }) = &internal_dns_config.zone_type
                    else {
                        unreachable!();
                    };

                    assert_eq!(internal_dns.dns_address, *orig_dns_address);
                }
                _ => panic!("unexpected added zone {z:?}"),
            }
        }
    }
    assert_eq!(added_count, 1);

    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

/// Deploy all configs (simulating blueprint execution) then generate a new
/// inventory collection that sees them.
fn sim_update_collection_from_blueprint(
    sim: &mut ReconfiguratorCliTestState,
    blueprint: &Blueprint,
) {
    sim.deploy_configs_to_active_sleds(
        "deploy latest configs to all sleds",
        &blueprint,
    )
    .expect("deployed configs");

    let active_nexus_zones =
        get_nexus_ids_at_generation(&blueprint, blueprint.nexus_generation);
    let not_yet_nexus_zones = get_nexus_ids_at_generation(
        &blueprint,
        blueprint.nexus_generation.next(),
    );
    sim.change_state("update active Nexus zones", |state| {
        // We set Nexus zone state on the `SimConfig` here rather than the
        // `SystemDescription`, because the latter doesn't have any effect on
        // planning.
        //
        // TODO(#12129): We need a single source of truth for Nexus zones; it
        // should probably be the `SystemDescription`, not `SimConfig`.
        state
            .config_mut()
            .set_explicit_active_nexus_zones(Some(active_nexus_zones));
        state
            .config_mut()
            .set_explicit_not_yet_nexus_zones(Some(not_yet_nexus_zones));
        Ok(())
    })
    .unwrap();

    sim.generate_inventory("inventory with latest configs")
        .expect("generated inventory");
}

/// Simulate MGS host OS update completion for all pending host phase 1
/// updates in the blueprint. For each sled with a pending update, toggle the
/// active phase 1 flash slot and boot disk to the other slot, and write the
/// target hashes there.
///
/// Returns `true` if any host OS updates were simulated.
fn sim_complete_pending_host_os_updates(
    sim: &mut ReconfiguratorCliTestState,
    blueprint: &Blueprint,
    target_phase_1_hash: ArtifactHash,
    target_phase_2_hash: ArtifactHash,
) -> bool {
    let serials: Vec<&str> = blueprint
        .pending_mgs_updates
        .iter()
        .filter(|u| matches!(u.details, PendingMgsUpdateDetails::HostPhase1(_)))
        .map(|u| u.baseboard_id.serial_number.as_str())
        .collect();

    if serials.is_empty() {
        return false;
    }

    sim.change_state("simulate MGS host OS update completion", |state| {
        let description = state.system_mut().description_mut();
        for serial in &serials {
            let sled_id = description.serial_to_sled_id(serial)?;
            // Toggle the slot.
            let new_slot = description
                .get_sled(sled_id)?
                .sp_host_phase_1_active_slot()
                .expect("simulated sleds have an active phase 1 slot")
                .toggled();
            let (slot_a, slot_b) = match new_slot {
                M2Slot::A => (Some(target_phase_1_hash), None),
                M2Slot::B => (None, Some(target_phase_1_hash)),
            };
            description.sled_update_host_phase_1_artifacts(
                sled_id,
                Some(new_slot),
                slot_a,
                slot_b,
            )?;
            let (slot_a, slot_b) = match new_slot {
                M2Slot::A => (Some(target_phase_2_hash), None),
                M2Slot::B => (None, Some(target_phase_2_hash)),
            };
            description.sled_update_host_phase_2_artifacts(
                sled_id,
                Some(new_slot),
                slot_a,
                slot_b,
            )?;
        }
        Ok(())
    })
    .unwrap();

    true
}

macro_rules! fake_zone_artifact {
    ($kind: ident, $version: expr, $hash: expr) => {
        Artifact {
            version: $version,
            tags: KnownArtifactTags::Zone(ZoneTags {
                zone_name: ZoneKind::$kind.artifact_id_name().to_string(),
            })
            .to_tags()
            .unwrap(),
            hash: $hash,
            length: 0,
        }
    };
}

const MEASUREMENT_HASH1: ArtifactHash = ArtifactHash([0xaa; 32]);
const MEASUREMENT_HASH2: ArtifactHash = ArtifactHash([0xbb; 32]);
// Always include this hash for test purposes
const MEASUREMENT_HASH_ALWAYS: ArtifactHash = ArtifactHash([0xcc; 32]);

fn create_measurement_artifacts_at_version(
    version: &ArtifactVersion,
    measurement_hash: ArtifactHash,
) -> ArtifactSet {
    let zones =
        create_artifacts_for_version(WhichVersion::InitialSystemVersion);

    let corpus = [
        Artifact {
            version: version.clone(),
            tags: KnownArtifactTags::MeasurementCorpus.to_tags().unwrap(),
            hash: MEASUREMENT_HASH_ALWAYS,
            length: 0,
        },
        Artifact {
            version: version.clone(),
            tags: KnownArtifactTags::MeasurementCorpus.to_tags().unwrap(),
            hash: measurement_hash,
            length: 0,
        },
    ];

    zones.into_iter().chain(corpus).collect()
}

/// Selects a canned set of version strings and host OS hashes for
/// [`create_artifacts_for_version`].
#[derive(Clone, Copy, Debug)]
enum WhichVersion {
    /// Use a version and host OS hashes that match the initial system state
    /// (set up by `with_target_release_0_0_1`), so the planner does not issue
    /// any updates if you set the system's target release to one built from
    /// these artifacts.
    InitialSystemVersion,

    /// Construct a list of artifact versions that differ from the initial
    /// system state so the planner issues host OS and zone updates. This does
    /// not include SP and RoT updates. (If a test needs that in the future,
    /// either this variant should be extended or another variant should be
    /// added.)
    UpdatedHostOsAndZones,
}

impl WhichVersion {
    fn version(self) -> ArtifactVersion {
        match self {
            WhichVersion::InitialSystemVersion => {
                ArtifactVersion::new_static("1.0.0-freeform")
                    .expect("parsed artifact version")
            }
            WhichVersion::UpdatedHostOsAndZones => {
                ArtifactVersion::new_static("2.0.0-freeform")
                    .expect("parsed artifact version")
            }
        }
    }

    /// Returns the host phase 1 and 2 hashes.
    fn host_phase_hashes(self) -> (ArtifactHash, ArtifactHash) {
        match self {
            WhichVersion::InitialSystemVersion => (
                ArtifactHash([1; 32]),
                // This hash is the same as that set in the example system, so
                // that we simulate an environment that does not need SP
                // component updates.
                ArtifactHash(hex_literal::hex!(
                    "4a07d9994c760188e5c9faf538be61a2d7aa07017159eea66b338d86151b3fd5"
                )),
            ),
            WhichVersion::UpdatedHostOsAndZones => {
                // These are new hashes that differ from the initial system
                // state, so that the planner issues host phase 1 and 2 updates.
                (ArtifactHash([2; 32]), ArtifactHash([3; 32]))
            }
        }
    }

    /// Returns the artifact hash used for zone images at this version.
    ///
    /// The two versions use different hashes so that the planner sees them as
    /// distinct artifacts.
    ///
    /// Note that `BlueprintZoneImageSource` compares both the version and the
    /// hash. If we changed the version but not the hash, then the planner would
    /// issue updates. But the Oxide system generally assumes that there's a 1:1
    /// mapping between versions and hashes (see RFD 554), and using separate
    /// hashes means the test is more honest about what's going on.
    fn zone_artifact_hash(self) -> ArtifactHash {
        match self {
            WhichVersion::InitialSystemVersion => ArtifactHash([0; 32]),
            WhichVersion::UpdatedHostOsAndZones => ArtifactHash([4; 32]),
        }
    }
}

fn create_artifacts_for_version(which: WhichVersion) -> ArtifactSet {
    let version = which.version();
    let (host_phase_1_hash, host_phase_2_hash) = which.host_phase_hashes();
    let zone_hash = which.zone_artifact_hash();

    ArtifactSet::from_iter([
        // Omit `BoundaryNtp` because it has the same artifact name as
        // `InternalNtp`.
        fake_zone_artifact!(Clickhouse, version.clone(), zone_hash),
        fake_zone_artifact!(ClickhouseKeeper, version.clone(), zone_hash),
        fake_zone_artifact!(ClickhouseServer, version.clone(), zone_hash),
        fake_zone_artifact!(CockroachDb, version.clone(), zone_hash),
        fake_zone_artifact!(Crucible, version.clone(), zone_hash),
        fake_zone_artifact!(CruciblePantry, version.clone(), zone_hash),
        fake_zone_artifact!(ExternalDns, version.clone(), zone_hash),
        fake_zone_artifact!(InternalDns, version.clone(), zone_hash),
        fake_zone_artifact!(InternalNtp, version.clone(), zone_hash),
        fake_zone_artifact!(Nexus, version.clone(), zone_hash),
        fake_zone_artifact!(Oximeter, version.clone(), zone_hash),
        Artifact {
            version: version.clone(),
            tags: KnownArtifactTags::OsPhase1(OsPhase1Tags {
                os_board: OsBoard::GIMLET,
                os_variant: OsVariant::Host,
            })
            .to_tags()
            .unwrap(),
            hash: host_phase_1_hash,
            length: 0,
        },
        Artifact {
            version: version.clone(),
            tags: KnownArtifactTags::OsPhase2(OsPhase2Tags {
                os_variant: OsVariant::Host,
            })
            .to_tags()
            .unwrap(),
            hash: host_phase_2_hash,
            length: 0,
        },
        Artifact {
            version: ArtifactVersion::new("0.0.1").unwrap(),
            tags: KnownArtifactTags::Sp(SpTags {
                sp_board: sp_sim::SIM_GIMLET_BOARD.to_string(),
            })
            .to_tags()
            .unwrap(),
            // The WhichVersion enum does not currently have a variant for
            // a different SP version, so we hardcode the hash here. If
            // WhichVersion gains such a variant, this would be the place to
            // change.
            hash: ArtifactHash([0; 32]),
            length: 0,
        },
        Artifact {
            version: ArtifactVersion::new("0.0.1").unwrap(),
            tags: KnownArtifactTags::Rot(RotTags {
                rot_board: sp_sim::SIM_ROT_BOARD.to_string(),
                rot_rkth: Some(RotKeyTableHash(FAKE_ROT_RKTH.into())),
                rot_slot: RotSlot::B,
            })
            .to_tags()
            .unwrap(),
            // The WhichVersion enum does not currently have a variant for
            // a different RoT version, so we hardcode the hash here. If
            // WhichVersion gains such a variant, this would be the place to
            // change.
            hash: ArtifactHash([0; 32]),
            length: 0,
        },
        Artifact {
            version: ArtifactVersion::new("0.0.1").unwrap(),
            tags: KnownArtifactTags::RotBootloader(RotBootloaderTags {
                rot_board: sp_sim::SIM_ROT_BOARD.to_string(),
                rot_rkth: Some(RotKeyTableHash(FAKE_ROT_RKTH.into())),
            })
            .to_tags()
            .unwrap(),
            // The WhichVersion enum does not currently have a variant for a
            // different RoT stage 0 version, so we hardcode the hash here. If
            // WhichVersion gains such a variant, this would be the place to
            // change.
            hash: ArtifactHash([0; 32]),
            length: 0,
        },
        Artifact {
            version: ArtifactVersion::new("0.0.1").unwrap(),
            tags: KnownArtifactTags::MeasurementCorpus.to_tags().unwrap(),
            hash: ArtifactHash(hex_literal::hex!(
                "b0db8f64463a377a302082c5752056ee191adf904daa625d38a2094059f55248"
            )),
            length: 0,
        },
        Artifact {
            version: ArtifactVersion::new("0.0.1").unwrap(),
            tags: KnownArtifactTags::MeasurementCorpus.to_tags().unwrap(),
            hash: ArtifactHash(hex_literal::hex!(
                "dbea4039b6ed82dbdd8d794d398a5c647ffa6991bd7d063702c2acbc7a0b90c7"
            )),
            length: 0,
        },
    ])
}

/// Ensure that dependent zones (here just Crucible Pantry) are updated
/// before Nexus.
#[test]
fn test_update_crucible_pantry_before_nexus() {
    static TEST_NAME: &str = "update_crucible_pantry_before_nexus";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // We should start with nothing to do.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    // All zones should be sourced from the initial 0.0.1 target release by
    // default.
    assert!(blueprint1.in_service_zones().all(|(_, z)| matches!(
        &z.image_source,
        BlueprintZoneImageSource::Artifact { version, hash: _ }
            if version == &BlueprintArtifactVersion::Available {
                version: ArtifactVersion::new_const("0.0.1")
            }
    )));

    // Manually specify a TUF repo with fake zone images.
    let which = WhichVersion::InitialSystemVersion;
    let version = which.version();
    let fake_hash = ArtifactHash([0; 32]);
    let image_source = BlueprintZoneImageSource::Artifact {
        version: BlueprintArtifactVersion::Available {
            version: version.clone(),
        },
        hash: fake_hash,
    };
    let artifacts = create_artifacts_for_version(which);
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts,
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });
    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    // Some helper predicates for the assertions below.
    let is_old_nexus = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_nexus()
            && matches!(
                &zone.image_source,
                BlueprintZoneImageSource::Artifact { version, hash: _ }
                    if version == &BlueprintArtifactVersion::Available {
                        version: ArtifactVersion::new_const("0.0.1")
                    }
            )
    };
    let is_up_to_date_nexus = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_nexus() && zone.image_source == image_source
    };
    let is_old_pantry = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_crucible_pantry()
            && matches!(
                &zone.image_source,
                BlueprintZoneImageSource::Artifact { version, hash: _ }
                    if version == &BlueprintArtifactVersion::Available {
                        version: ArtifactVersion::new_const("0.0.1")
                    }
            )
    };
    let is_up_to_date_pantry = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_crucible_pantry() && zone.image_source == image_source
    };

    // Manually update all zones except CruciblePantry and Nexus.
    let blueprint2 = sim
        .blueprint_edit_latest_raw(
            "update zones other than Nexus and pantry",
            |bp| {
                for mut zone in bp
                    .sleds
                    .values_mut()
                    .flat_map(|config| config.zones.iter_mut())
                    .filter(|z| {
                        !z.zone_type.is_nexus()
                            && !z.zone_type.is_crucible_pantry()
                    })
                {
                    zone.image_source = BlueprintZoneImageSource::Artifact {
                        version: BlueprintArtifactVersion::Available {
                            version: version.clone(),
                        },
                        hash: fake_hash,
                    };
                }
                Ok(())
            },
        )
        .unwrap();

    let expected_new_nexus_zones =
        sim.current_description().target_nexus_zone_count();
    let expected_pantries =
        sim.current_description().target_crucible_pantry_zone_count();

    // We should now have iterations of expunge/cleanup/add iterations for
    // the Crucible Pantry zones.
    let mut parent = blueprint2;

    let mut old_pantries = expected_pantries;
    let mut expunging_pantries = 0;
    let mut added_pantries = 0;
    let mut i = 0;

    while old_pantries > 0
        || expunging_pantries > 0
        || added_pantries != expected_pantries
    {
        let blueprint_name = format!("expunging_crucible_pantry_{i}");
        i += 1;

        sim_update_collection_from_blueprint(&mut sim, &parent);
        let blueprint = sim.run_planner().expect("planning succeeded");

        {
            let summary = blueprint.diff_since_blueprint(&parent);
            assert!(summary.diff.external_networking_generation.is_unchanged());
            eprintln!("diff to {blueprint_name}: {}", summary.display());
            for sled in summary.diff.sleds.modified_values_diff() {
                assert!(sled.zones.removed.is_empty());

                for modified_zone in sled.zones.modified_diff() {
                    assert!(matches!(
                        *modified_zone.zone_type.before,
                        BlueprintZoneType::CruciblePantry(_)
                    ));
                    // If the zone was previously in-service, it gets
                    // expunged.
                    if modified_zone.disposition.before.is_in_service() {
                        assert!(matches!(
                            modified_zone.image_source.before,
                            BlueprintZoneImageSource::Artifact {
                                version,
                                hash: _,
                            } if version == &BlueprintArtifactVersion::Available {
                                version: ArtifactVersion::new_const("0.0.1")
                            }
                        ));
                        assert!(modified_zone.disposition.after.is_expunged(),);
                        old_pantries -= 1;
                        expunging_pantries += 1;
                    }

                    // If the zone was previously expunged and not ready for
                    // cleanup, it should be marked ready-for-cleanup
                    if modified_zone.disposition.before.is_expunged()
                        && !modified_zone
                            .disposition
                            .before
                            .is_ready_for_cleanup()
                    {
                        assert!(
                            modified_zone
                                .disposition
                                .after
                                .is_ready_for_cleanup(),
                        );

                        expunging_pantries -= 1;
                    }
                }

                for zone in &sled.zones.added {
                    match zone.zone_type {
                        BlueprintZoneType::CruciblePantry(_) => {
                            assert_eq!(zone.image_source, image_source);
                            added_pantries += 1;
                        }
                        _ => panic!("Unexpected zone add: {zone:?}"),
                    }
                }
            }
        }

        parent = blueprint;
    }
    let mut blueprint = parent;

    // All Crucible Pantries should now be updated.
    assert_eq!(
        blueprint
            .in_service_zones()
            .filter(|(_, z)| is_up_to_date_pantry(z))
            .count(),
        CRUCIBLE_PANTRY_REDUNDANCY
    );

    // All old Pantry zones should now be expunged and ready for cleanup.
    assert_eq!(
        blueprint
            .expunged_zones(
                ZoneRunningStatus::Shutdown,
                BlueprintExpungedZoneAccessReason::Test
            )
            .filter(|(_, z)| is_old_pantry(z))
            .count(),
        CRUCIBLE_PANTRY_REDUNDANCY
    );

    // Nexus should deploy new zones, but keep the old ones running.
    sim_update_collection_from_blueprint(&mut sim, &blueprint);
    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        let mut modified_sleds = 0;
        for sled in summary.diff.sleds.modified_values_diff() {
            assert!(sled.zones.removed.is_empty());
            assert_eq!(sled.zones.added.len(), 1);
            let added = sled.zones.added.first().unwrap();
            let BlueprintZoneType::Nexus(nexus_zone) = &added.zone_type else {
                panic!("Unexpected zone type: {:?}", added.zone_type);
            };
            assert_eq!(
                nexus_zone.nexus_generation,
                NexusGeneration::new().next()
            );
            assert_eq!(&added.image_source, &image_source);
            modified_sleds += 1;
        }
        assert_eq!(modified_sleds, expected_new_nexus_zones);
        assert_eq!(
            new_blueprint.external_networking_generation,
            blueprint.external_networking_generation.next()
        );
    }
    blueprint = new_blueprint;

    // Now we can update Nexus, because all of its dependent zones
    // are up-to-date w/r/t the new repo.
    //
    // First, we'll expect the nexus generation to get bumped.
    let active_nexus_zones =
        get_nexus_ids_at_generation(&blueprint, NexusGeneration::new());
    let not_yet_nexus_zones =
        get_nexus_ids_at_generation(&blueprint, NexusGeneration::new().next());

    assert_eq!(active_nexus_zones.len(), NEXUS_REDUNDANCY);
    assert_eq!(not_yet_nexus_zones.len(), NEXUS_REDUNDANCY);

    sim_update_collection_from_blueprint(&mut sim, &blueprint);
    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        assert!(summary.has_changes(), "Should have bumped nexus generation");
        assert_eq!(
            summary.diff.nexus_generation.before.next(),
            *summary.diff.nexus_generation.after,
        );
        assert!(summary.diff.sleds.modified_values_diff().next().is_none());
        // Bumping the nexus generation doesn't change which zones are
        // in-service, so doesn't change the external networking config.
        assert_eq!(
            new_blueprint.external_networking_generation,
            blueprint.external_networking_generation,
        );
    }
    blueprint = new_blueprint;

    let mut parent = blueprint;
    for i in 9..=12 {
        sim_update_collection_from_blueprint(&mut sim, &parent);
        let blueprint = sim.run_planner().expect("planning succeeded");

        {
            let summary = blueprint.diff_since_blueprint(&parent);
            eprintln!("{}", summary.display());
            assert!(summary.has_changes(), "No changes at iteration {i}");
            let mut did_external_networking_change = false;
            for sled in summary.diff.sleds.modified_values_diff() {
                assert!(sled.zones.added.is_empty());
                assert!(sled.zones.removed.is_empty());
                for modified_zone in sled.zones.modified_diff() {
                    // We're only modifying Nexus zones on the old image
                    assert!(matches!(
                        *modified_zone.zone_type.before,
                        BlueprintZoneType::Nexus(_)
                    ));
                    assert!(matches!(
                        modified_zone.image_source.before,
                        BlueprintZoneImageSource::Artifact {
                            version,
                            hash: _,
                        } if version == &BlueprintArtifactVersion::Available {
                            version: ArtifactVersion::new_const("0.0.1")
                        }
                    ));

                    // If the zone was previously in-service, it gets
                    // expunged, which changes the external networking config.
                    if modified_zone.disposition.before.is_in_service() {
                        assert!(modified_zone.disposition.after.is_expunged());
                        did_external_networking_change = true;
                    }

                    // If the zone was previously expunged and not ready for
                    // cleanup, it should be marked ready-for-cleanup. This does
                    // not change the external networking config.
                    if modified_zone.disposition.before.is_expunged()
                        && !modified_zone
                            .disposition
                            .before
                            .is_ready_for_cleanup()
                    {
                        assert!(
                            modified_zone
                                .disposition
                                .after
                                .is_ready_for_cleanup(),
                        );
                    }
                }
            }

            if did_external_networking_change {
                assert_eq!(
                    *summary.diff.external_networking_generation.after,
                    summary.diff.external_networking_generation.before.next(),
                );
            } else {
                assert!(
                    summary.diff.external_networking_generation.is_unchanged()
                );
            }
        }
        parent = blueprint;
    }

    // Everything's up-to-date in Kansas City!
    let blueprint12 = parent;
    assert_eq!(
        blueprint12
            .in_service_zones()
            .filter(|(_, z)| is_up_to_date_nexus(z))
            .count(),
        NEXUS_REDUNDANCY,
    );
    assert_eq!(
        blueprint12.in_service_zones().filter(|(_, z)| is_old_nexus(z)).count(),
        0,
    );

    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_update_cockroach() {
    static TEST_NAME: &str = "update_cockroach";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");
    let mut blueprint = sim.assert_latest_blueprint_is_blippy_clean();

    // Update the example system and blueprint, as a part of test set-up.
    //
    // Ask for COCKROACHDB_REDUNDANCY cockroach nodes

    // If this assertion breaks - which would be okay - we should delete all
    // these planning steps explicitly including a base set of CRDB zones.
    sim.change_description("ask for cockroach nodes", |desc| {
        assert_eq!(
            desc.target_cockroachdb_zone_count(),
            0,
            "We expect the system is initialized without cockroach zones"
        );
        desc.set_target_cockroachdb_zone_count(COCKROACHDB_REDUNDANCY);
        Ok(())
    })
    .unwrap();

    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        assert_eq!(summary.total_zones_added(), COCKROACHDB_REDUNDANCY);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), 0);
    }
    blueprint = new_blueprint;
    sim_update_collection_from_blueprint(&mut sim, &blueprint);

    // We should have started with no specified TUF repo and nothing to do.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    // All zones should be sourced from the initial 0.0.1 target release by
    // default.
    eprintln!("{}", blueprint.display());
    assert!(blueprint.in_service_zones().all(|(_, z)| matches!(
        &z.image_source,
        BlueprintZoneImageSource::Artifact { version, hash: _ }
            if version == &BlueprintArtifactVersion::Available {
                version: ArtifactVersion::new_const("0.0.1")
            }
    )));

    // This test "starts" here -- we specify a new TUF repo with an updated
    // CockroachDB image. We create a new TUF repo where version of
    // CockroachDB has been updated out of the 0.0.1 repo.
    //
    // The planner should avoid doing this update until it has confirmation
    // from inventory that the cluster is healthy.

    let which = WhichVersion::InitialSystemVersion;
    let version = which.version();
    let fake_hash = ArtifactHash([0; 32]);
    let image_source = BlueprintZoneImageSource::Artifact {
        version: BlueprintArtifactVersion::Available {
            version: version.clone(),
        },
        hash: fake_hash,
    };
    let artifacts = create_artifacts_for_version(which);
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts,
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });
    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    // Manually update all zones except Cockroach
    //
    // We just specified a new TUF repo, everything is going to shift from
    // the initial 0.0.1 repo to this new repo.
    blueprint = sim
        .blueprint_edit_latest_raw("update non-crdb zones", |bp| {
            for mut zone in bp
                .sleds
                .values_mut()
                .flat_map(|config| config.zones.iter_mut())
                .filter(|z| !z.zone_type.is_cockroach())
            {
                zone.image_source = BlueprintZoneImageSource::Artifact {
                    version: BlueprintArtifactVersion::Available {
                        version: version.clone(),
                    },
                    hash: fake_hash,
                };
            }
            Ok(())
        })
        .unwrap();
    sim_update_collection_from_blueprint(&mut sim, &blueprint);

    // Some helper predicates for the assertions below.
    const GOAL_REDUNDANCY: u64 = COCKROACHDB_REDUNDANCY as u64;
    let is_old_cockroach = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_cockroach()
            && matches!(
                &zone.image_source,
                BlueprintZoneImageSource::Artifact { version, hash: _ }
                    if version == &BlueprintArtifactVersion::Available {
                        version: ArtifactVersion::new_const("0.0.1")
                    }
            )
    };
    let is_up_to_date_cockroach = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_cockroach() && zone.image_source == image_source
    };
    let create_valid_looking_status = || {
        let mut result = BTreeMap::new();
        for i in 1..=COCKROACHDB_REDUNDANCY {
            result.insert(
                cockroach_admin_types::node::InternalNodeId(i.to_string()),
                CockroachStatus {
                    ranges_underreplicated: Some(0),
                    liveness_live_nodes: Some(GOAL_REDUNDANCY),
                },
            );
        }
        result
    };

    // If we have missing info in our inventory, the
    // planner will not update any Cockroach zones.
    sim.inventory_edit_latest_raw("no cockroach status", |collection| {
        collection.cockroach_status = BTreeMap::new();
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::CockroachDb);

    // If we don't have valid statuses from enough internal DNS zones, we
    // will refuse to update.
    sim.inventory_edit_latest_raw("too few cockroach statuses", |collection| {
        collection.cockroach_status = create_valid_looking_status();
        collection.cockroach_status.pop_first();
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::CockroachDb);

    // If we have any non-zero "ranges_underreplicated" in in our inventory,
    // the planner will not update any Cockroach zones.
    sim.inventory_edit_latest_raw("ranges underreplicated", |collection| {
        collection.cockroach_status = create_valid_looking_status();
        *collection.cockroach_status.values_mut().next().unwrap() =
            CockroachStatus {
                ranges_underreplicated: Some(1),
                liveness_live_nodes: Some(GOAL_REDUNDANCY),
            };
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::CockroachDb);

    // If we don't have enough live nodes, we won't update Cockroach zones.
    sim.inventory_edit_latest_raw("too few live nodes", |collection| {
        collection.cockroach_status = create_valid_looking_status();
        *collection.cockroach_status.values_mut().next().unwrap() =
            CockroachStatus {
                ranges_underreplicated: Some(0),
                liveness_live_nodes: Some(GOAL_REDUNDANCY - 1),
            };
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::CockroachDb);

    // Once we have zero underreplicated ranges, we can start to update
    // Cockroach zones.
    //
    // We'll update one zone at a time, from the initial 0.0.1 artifact to
    // the new TUF repo artifact.
    for i in 1..=COCKROACHDB_REDUNDANCY {
        // Keep setting this value in a loop;
        // "sim_update_collection_from_blueprint" resets it.
        sim.inventory_edit_latest_raw("valid cockroach status", |collection| {
            collection.cockroach_status = create_valid_looking_status();
            Ok(())
        })
        .unwrap();

        println!("Updating cockroach {i} of {COCKROACHDB_REDUNDANCY}");
        blueprint = sim.run_planner().expect("planning succeeded");

        assert_eq!(
            blueprint
                .in_service_zones()
                .filter(|(_, z)| is_old_cockroach(z))
                .count(),
            COCKROACHDB_REDUNDANCY - i
        );
        assert_eq!(
            blueprint
                .in_service_zones()
                .filter(|(_, z)| is_up_to_date_cockroach(z))
                .count(),
            i
        );
        sim_update_collection_from_blueprint(&mut sim, &blueprint);
    }

    // Validate that we have no further changes to make, once all Cockroach
    // zones have been updated.
    sim.inventory_edit_latest_raw("valid cockroach status", |collection| {
        collection.cockroach_status = create_valid_looking_status();
        Ok(())
    })
    .unwrap();

    // Note that we use `InputUnchanged` here because we just updated the
    // collection.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    // Validate that we do not flip back to the 0.0.1 artifact after
    // performing the update.
    sim.inventory_edit_latest_raw("invalid cockroach status", |collection| {
        collection.cockroach_status = create_valid_looking_status();
        collection
            .cockroach_status
            .values_mut()
            .next()
            .unwrap()
            .ranges_underreplicated = Some(1);
        Ok(())
    })
    .unwrap();
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_update_boundary_ntp() {
    static TEST_NAME: &str = "update_boundary_ntp";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");

    // The example system creates three internal NTP zones, and zero
    // boundary NTP zones. This is a little arbitrary, but we're checking it
    // here: the lack of boundary NTP zones means we need to perform some
    // manual promotion of "internal -> boundary NTP", as documented below.

    let collection = sim.inventory(CollectionId::Latest).unwrap();
    assert_eq!(
        collection
            .all_running_omicron_zones()
            .filter(|zone_config| { zone_config.zone_type.is_ntp() })
            .count(),
        3,
    );
    assert_eq!(
        collection
            .all_running_omicron_zones()
            .filter(|zone_config| { zone_config.zone_type.is_boundary_ntp() })
            .count(),
        0,
    );

    // Update the example system and blueprint, as a part of test set-up.
    //
    // Ask for BOUNDARY_NTP_REDUNDANCY boundary NTP zones.
    //
    // To pull this off, we need to have AT LEAST ONE boundary NTP zone
    // that already exists. We'll perform a manual promotion first, then
    // ask for the other boundary NTP zones.

    let blueprint = sim
        .blueprint_edit_latest_raw("manually promote NTP zone", |bp| {
            let mut zone = bp
                .sleds
                .values_mut()
                .flat_map(|config| config.zones.iter_mut())
                .find(|z| z.zone_type.is_ntp())
                .unwrap();
            let address = match zone.zone_type {
                BlueprintZoneType::InternalNtp(
                    blueprint_zone_type::InternalNtp { address },
                ) => address,
                _ => panic!("should be internal NTP?"),
            };
            let ip_config = PrivateIpConfig::new_ipv6(
                Ipv6Addr::LOCALHOST,
                Ipv6Net::new(Ipv6Addr::LOCALHOST, 64).unwrap(),
            )
            .unwrap();

            // The contents here are all lies, but it's just stored
            // as plain-old-data for the purposes of this test, so
            // it doesn't need to be real.
            zone.zone_type = BlueprintZoneType::BoundaryNtp(
                blueprint_zone_type::BoundaryNtp {
                    address,
                    ntp_servers: vec![],
                    dns_servers: vec![],
                    domain: None,
                    nic: NetworkInterface {
                        id: Uuid::new_v4(),
                        kind: NetworkInterfaceKind::Service {
                            id: Uuid::new_v4(),
                        },
                        name: "ntp-0".parse().unwrap(),
                        ip_config,
                        mac: MacAddr::random_system(),
                        vni: Vni::SERVICES_VNI,
                        primary: true,
                        slot: 0,
                    },
                    external_ip: OmicronZoneExternalSnat::Ipv6Only(
                        OmicronZoneExternalSnatIpv6 {
                            id: ExternalIpUuid::new_v4(),
                            snat_cfg: SourceNatConfigV6::new(
                                Ipv6Addr::LOCALHOST,
                                0,
                                0x4000 - 1,
                            )
                            .unwrap(),
                        },
                    ),
                },
            );
            Ok(())
        })
        .unwrap();
    sim_update_collection_from_blueprint(&mut sim, &blueprint);

    // We should have one boundary NTP zone now.
    assert_eq!(
        sim.inventory(CollectionId::Latest)
            .unwrap()
            .all_running_omicron_zones()
            .filter(|zone_config| { zone_config.zone_type.is_boundary_ntp() })
            .count(),
        1,
    );

    // Use that boundary NTP zone to promote others.
    sim.change_description("make more boundary NTP zones", |desc| {
        desc.set_target_boundary_ntp_zone_count(BOUNDARY_NTP_REDUNDANCY);
        Ok(())
    })
    .unwrap();
    let new_blueprint = sim.run_planner().expect("planning succeeded");

    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        assert_eq!(summary.total_zones_added(), BOUNDARY_NTP_REDUNDANCY - 1);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), BOUNDARY_NTP_REDUNDANCY - 1);
    }
    let blueprint = new_blueprint;
    sim_update_collection_from_blueprint(&mut sim, &blueprint);

    assert_eq!(
        sim.inventory(CollectionId::Latest)
            .unwrap()
            .all_running_omicron_zones()
            .filter(|zone_config| { zone_config.zone_type.is_boundary_ntp() })
            .count(),
        BOUNDARY_NTP_REDUNDANCY
    );

    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        assert_eq!(summary.total_zones_added(), 0);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), BOUNDARY_NTP_REDUNDANCY - 1);
    }
    let blueprint = new_blueprint;

    // We should have started with no specified TUF repo and nothing to do.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::DeployLatestConfigs,
    );

    // All zones should be sourced from the 0.0.1 repo by default.
    assert!(blueprint.in_service_zones().all(|(_, z)| matches!(
        &z.image_source,
        BlueprintZoneImageSource::Artifact { version, hash: _ }
            if version == &BlueprintArtifactVersion::Available {
                version: ArtifactVersion::new_const("0.0.1")
            }
    )));

    // This test "starts" here -- we specify a new TUF repo with an updated
    // Boundary NTP image. We create a new TUF repo where version of
    // Boundary NTP has been updated out of the 0.0.1 repo.
    //
    // The planner should avoid doing this update until it has confirmation
    // from inventory that the cluster is healthy.

    let which = WhichVersion::InitialSystemVersion;
    let version = which.version();
    let fake_hash = ArtifactHash([0; 32]);
    let image_source = BlueprintZoneImageSource::Artifact {
        version: BlueprintArtifactVersion::Available {
            version: version.clone(),
        },
        hash: fake_hash,
    };
    let artifacts = create_artifacts_for_version(which);
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts,
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });
    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    // Manually update all zones except boundary NTP
    //
    // We just specified a new TUF repo, everything is going to shift from
    // the 0.0.1 repo to this new repo.
    let blueprint = sim
        .blueprint_edit_latest_raw("manually update zones", |bp| {
            for mut zone in bp
                .sleds
                .values_mut()
                .flat_map(|config| config.zones.iter_mut())
                .filter(|z| !z.zone_type.is_boundary_ntp())
            {
                zone.image_source = BlueprintZoneImageSource::Artifact {
                    version: BlueprintArtifactVersion::Available {
                        version: version.clone(),
                    },
                    hash: fake_hash,
                };
            }
            Ok(())
        })
        .unwrap();
    sim_update_collection_from_blueprint(&mut sim, &blueprint);

    // Some helper predicates for the assertions below.
    let is_old_boundary_ntp = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_boundary_ntp()
            && matches!(
                &zone.image_source,
                BlueprintZoneImageSource::Artifact { version, hash: _ }
                    if version == &BlueprintArtifactVersion::Available {
                        version: ArtifactVersion::new_const("0.0.1")
                    }
            )
    };
    let old_boundary_ntp_count = |blueprint: &Blueprint| -> usize {
        blueprint
            .in_service_zones()
            .filter(|(_, z)| is_old_boundary_ntp(z))
            .count()
    };
    let is_up_to_date_boundary_ntp = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_boundary_ntp() && zone.image_source == image_source
    };
    let up_to_date_boundary_ntp_count = |blueprint: &Blueprint| -> usize {
        blueprint
            .in_service_zones()
            .filter(|(_, z)| is_up_to_date_boundary_ntp(z))
            .count()
    };

    let set_valid_looking_timesync = |collection: &mut Collection| {
        let mut ntp_timesync = IdOrdMap::<TimeSync>::new();

        for sled in &collection.sled_agents {
            let config = &sled
                .last_reconciliation
                .as_ref()
                .unwrap_or_else(|| panic!("Sled missing ledger? {sled:?}"))
                .last_reconciled_config;

            let Some(zone_id) =
                config.zones.iter().find_map(|zone| match zone.zone_type {
                    OmicronZoneType::BoundaryNtp { .. }
                    | OmicronZoneType::InternalNtp { .. } => Some(zone.id),
                    _ => None,
                })
            else {
                // Sled without NTP
                continue;
            };

            ntp_timesync
                .insert_unique(TimeSync { zone_id, synced: true })
                .expect("NTP zone with same zone ID seen repeatedly");
        }
        collection.ntp_timesync = ntp_timesync;
    };

    let sim_set_valid_looking_timesync =
        |sim: &mut ReconfiguratorCliTestState| {
            sim.inventory_edit_latest_raw("valid NTP status", |collection| {
                set_valid_looking_timesync(collection);
                Ok(())
            })
            .unwrap();
        };

    // If we have missing info in our inventory, the
    // planner will not update any boundary NTP zones.
    sim.inventory_edit_latest_raw("no timesync status", |collection| {
        collection.ntp_timesync = IdOrdMap::new();
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::BoundaryNtp);

    // If we don't have enough info from boundary NTP nodes, we'll refuse to
    // update.
    sim.inventory_edit_latest_raw("too few NTP zones", |collection| {
        set_valid_looking_timesync(collection);
        let boundary_ntp_zone = collection
            .all_running_omicron_zones()
            .find_map(|z| {
                if let OmicronZoneType::BoundaryNtp { .. } = z.zone_type {
                    Some(z.id)
                } else {
                    None
                }
            })
            .unwrap();
        collection.ntp_timesync.remove(boundary_ntp_zone);
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::BoundaryNtp);

    // If we don't have enough explicitly synced nodes, we'll refuse to
    // update.
    sim.inventory_edit_latest_raw("unsynced NTP zones", |collection| {
        set_valid_looking_timesync(collection);
        let boundary_ntp_zone = collection
            .all_running_omicron_zones()
            .find_map(|z| {
                if let OmicronZoneType::BoundaryNtp { .. } = z.zone_type {
                    Some(z.id)
                } else {
                    None
                }
            })
            .unwrap();
        collection.ntp_timesync.get_mut(boundary_ntp_zone).unwrap().synced =
            false;
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::BoundaryNtp);

    // Once all nodes are timesync'd, we can start to update boundary NTP
    // zones.
    //
    // We'll update one zone at a time, from the 0.0.1 artifact to the new
    // TUF repo artifact.
    sim_set_valid_looking_timesync(&mut sim);

    //
    // Step 1:
    //
    // * Expunge old boundary NTP. This is treated as a "modified zone", here
    // and below.
    //
    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        eprintln!(
            "diff between blueprints (should be expunging \
                 boundary NTP using 0.0.1 artifact):\n{}",
            summary.display()
        );
        eprintln!("{}", new_blueprint.source);

        assert_eq!(summary.total_zones_added(), 0);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), 1);

        assert_eq!(
            *summary.diff.external_networking_generation.after,
            summary.diff.external_networking_generation.before.next(),
        );
    }
    let blueprint = new_blueprint;
    sim_update_collection_from_blueprint(&mut sim, &blueprint);
    sim_set_valid_looking_timesync(&mut sim);

    // NOTE: This is a choice! The current planner is opting to reduce the
    // redundancy count of boundary NTP zones for the duration of the
    // upgrade.
    assert_eq!(old_boundary_ntp_count(&blueprint), BOUNDARY_NTP_REDUNDANCY - 1);
    assert_eq!(up_to_date_boundary_ntp_count(&blueprint), 0);

    //
    // Step 2:
    //
    // On one sled:
    // * Finish expunging the boundary NTP zone (started in prior step)
    // + Add an internal NTP zone on the sled where that boundary NTP zone was
    //   expunged.
    // Since NTP is a non-discretionary zone, this is the default behavior.
    //
    // On another sled, do promotion to try to restore boundary NTP redundancy:
    // * Expunge an internal NTP zone
    // + Add it back as a boundary NTP zone
    //

    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        eprintln!(
            "diff between blueprints \
             (should be adding one internal NTP and \
              promoting another to boundary):\n{}",
            summary.display()
        );
        eprintln!("{}", new_blueprint.source);

        assert_eq!(summary.total_zones_added(), 2);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), 2);

        assert_eq!(
            *summary.diff.external_networking_generation.after,
            summary.diff.external_networking_generation.before.next(),
        );
    }
    let blueprint = new_blueprint;
    sim_update_collection_from_blueprint(&mut sim, &blueprint);
    sim_set_valid_looking_timesync(&mut sim);

    assert_eq!(old_boundary_ntp_count(&blueprint), 1);
    assert_eq!(up_to_date_boundary_ntp_count(&blueprint), 1);

    //
    // Step 3:
    //
    // Now that the sum of "old + new" boundary NTP zones ==
    // BOUNDARY_NTP_REDUNDANCY, we can finish the upgrade process.
    //
    // * Start expunging the remaining old boundary NTP zone
    // * Finish expunging the internal NTP zone (started in prior step)
    //

    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        eprintln!(
            "diff between blueprints \
             (should be expunging another boundary NTP):\n{}",
            summary.display()
        );
        eprintln!("{}", new_blueprint.source);

        assert_eq!(summary.total_zones_added(), 0);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), 2);

        assert_eq!(
            *summary.diff.external_networking_generation.after,
            summary.diff.external_networking_generation.before.next(),
        );
    }
    let blueprint = new_blueprint;
    sim_update_collection_from_blueprint(&mut sim, &blueprint);
    sim_set_valid_looking_timesync(&mut sim);

    assert_eq!(old_boundary_ntp_count(&blueprint), 0);
    assert_eq!(up_to_date_boundary_ntp_count(&blueprint), 1);

    //
    // Step 4:
    //
    // Promotion:
    // + Add a boundary NTP on a sled where there was an internal NTP
    // + Start expunging an internal NTP
    //
    // Cleanup:
    // * Finish expunging the boundary NTP running off of the 0.0.1
    //   artifact
    //

    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        eprintln!(
            "diff between blueprints \
             (should be adding promoting internal -> boundary NTP):\n{}",
            summary.display()
        );
        eprintln!("{}", new_blueprint.source);

        assert_eq!(summary.total_zones_added(), 2);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), 1);

        assert_eq!(
            *summary.diff.external_networking_generation.after,
            summary.diff.external_networking_generation.before.next(),
        );
    }
    let blueprint = new_blueprint;
    sim_update_collection_from_blueprint(&mut sim, &blueprint);
    sim_set_valid_looking_timesync(&mut sim);

    assert_eq!(old_boundary_ntp_count(&blueprint), 0);
    assert_eq!(up_to_date_boundary_ntp_count(&blueprint), 2);

    //
    // Step 5:
    //
    // Cleanup:
    // * Finish clearing out expunged internal NTP zones (added in prior step)
    //

    let new_blueprint = sim.run_planner().expect("planning succeeded");
    {
        let summary = new_blueprint.diff_since_blueprint(&blueprint);
        eprintln!(
            "diff between blueprints \
             (should be adding wrapping up internal NTP expungement):\n{}",
            summary.display()
        );
        eprintln!("{}", new_blueprint.source);

        assert_eq!(summary.total_zones_added(), 0);
        assert_eq!(summary.total_zones_removed(), 0);
        assert_eq!(summary.total_zones_modified(), 1);
        assert!(summary.diff.external_networking_generation.is_unchanged());
    }
    let blueprint = new_blueprint;
    sim_update_collection_from_blueprint(&mut sim, &blueprint);
    sim_set_valid_looking_timesync(&mut sim);

    assert_eq!(old_boundary_ntp_count(&blueprint), 0);
    assert_eq!(up_to_date_boundary_ntp_count(&blueprint), 2);

    // Validate that we have no further changes to make, once all Boundary
    // NTP zones have been updated.
    //
    // Note that we use `InputUnchanged` here because we just updated the
    // collection.
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    // Validate that we do not flip back to the 0.0.1 artifact after
    // performing the update, even if we lose timesync data.
    sim.inventory_edit_latest_raw("no timesync status", |collection| {
        collection.ntp_timesync = IdOrdMap::new();
        Ok(())
    })
    .unwrap();
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    logctx.cleanup_successful();
}

#[test]
fn test_update_internal_dns() {
    static TEST_NAME: &str = "update_internal_dns";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");
    let blueprint = sim.assert_latest_blueprint_is_blippy_clean();

    // All zones should be sourced from the initial TUF repo by default.
    assert!(blueprint.in_service_zones().all(|(_, z)| matches!(
        &z.image_source,
        BlueprintZoneImageSource::Artifact { version, hash: _ }
            if version == &BlueprintArtifactVersion::Available {
                version: ArtifactVersion::new_const("0.0.1")
            }
    )));

    // This test "starts" here -- we specify a new TUF repo with an updated
    // Internal DNS image. We create a new TUF repo where version of
    // Internal DNS has been updated to "1.0.0-freeform".
    //
    // The planner should avoid doing this update until it has confirmation
    // from inventory that the Internal DNS servers are ready.

    let which = WhichVersion::InitialSystemVersion;
    let version = which.version();
    let fake_hash = ArtifactHash([0; 32]);
    let image_source = BlueprintZoneImageSource::Artifact {
        version: BlueprintArtifactVersion::Available {
            version: version.clone(),
        },
        hash: fake_hash,
    };
    let artifacts = create_artifacts_for_version(which);
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts,
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });
    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    // Manually update all zones except Internal DNS
    //
    // We just specified a new TUF repo, everything is going to shift from
    // the 0.0.1 repo to this new repo.
    let mut blueprint = sim
        .blueprint_edit_latest_raw("manually update zones", |bp| {
            for mut zone in bp
                .sleds
                .values_mut()
                .flat_map(|config| config.zones.iter_mut())
                .filter(|z| !z.zone_type.is_internal_dns())
            {
                zone.image_source = BlueprintZoneImageSource::Artifact {
                    version: BlueprintArtifactVersion::Available {
                        version: version.clone(),
                    },
                    hash: fake_hash,
                };
            }
            Ok(())
        })
        .unwrap();
    sim_update_collection_from_blueprint(&mut sim, &blueprint);

    // Some helper predicates for the assertions below.
    let is_old_internal_dns = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_internal_dns()
            && matches!(
                &zone.image_source,
                BlueprintZoneImageSource::Artifact { version, hash: _ }
                    if version == &BlueprintArtifactVersion::Available {
                        version: ArtifactVersion::new_const("0.0.1")
                    }
            )
    };
    let is_up_to_date_internal_dns = |zone: &BlueprintZoneConfig| -> bool {
        zone.zone_type.is_internal_dns() && zone.image_source == image_source
    };
    let create_valid_looking_status = |bp: &Blueprint| {
        let mut result = IdOrdMap::new();
        for sled in bp.sleds.values() {
            for zone in &sled.zones {
                if zone.zone_type.is_internal_dns() {
                    result
                        .insert_unique(InternalDnsGenerationStatus {
                            zone_id: zone.id,
                            generation: bp.internal_dns_version,
                        })
                        .expect("Observed duplicate Internal DNS zones");
                }
            }
        }
        result
    };

    // If we have missing info in our inventory, the
    // planner will not update any Internal DNS zones.
    sim.inventory_edit_latest_raw("no status", |collection| {
        collection.internal_dns_generation_status = IdOrdMap::new();
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::InternalDns);

    // If we're missing info from even a single zone, we
    // will still refuse to update.
    sim.inventory_edit_latest_raw("missing node status", |collection| {
        collection.internal_dns_generation_status =
            create_valid_looking_status(&blueprint);
        let first_zone = collection
            .internal_dns_generation_status
            .iter()
            .next()
            .unwrap()
            .zone_id;
        collection
            .internal_dns_generation_status
            .remove(first_zone)
            .expect("Could not remove one status");
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::InternalDns);

    // If we have any out-of-sync generations in our inventory,
    // the planner will not update Internal DNS zones.
    sim.inventory_edit_latest_raw("out of sync gen", |collection| {
        collection.internal_dns_generation_status =
            create_valid_looking_status(&blueprint);
        // I'd rather have the generation be "too low", but we also reject
        // generations that are "too far ahead", so this works.
        collection
            .internal_dns_generation_status
            .iter_mut()
            .next()
            .unwrap()
            .generation = blueprint.internal_dns_version.next();
        Ok(())
    })
    .unwrap();
    let unchanged = sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );
    assert_waiting_on_service_recovery(&unchanged, ZoneKind::InternalDns);

    // Once we have valid DNS statuses, we can start to update Internal DNS
    // zones.
    //
    // We'll update one zone at a time, from the 0.0.1 artifact to the new
    // TUF repo artifact.
    for i in 1..=INTERNAL_DNS_REDUNDANCY {
        sim.inventory_edit_latest_raw("valid status", |collection| {
            collection.internal_dns_generation_status =
                create_valid_looking_status(&blueprint);
            Ok(())
        })
        .unwrap();

        // First blueprint: Remove an internal DNS zone

        println!(
            "Updating internal DNS {i} of {INTERNAL_DNS_REDUNDANCY} (expunge)"
        );
        let new_blueprint = sim.run_planner().expect("planning succeeded");
        {
            let summary = new_blueprint.diff_since_blueprint(&blueprint);
            assert_eq!(summary.total_zones_added(), 0);
            assert_eq!(summary.total_zones_removed(), 0);
            assert_eq!(summary.total_zones_modified(), 1);
        }
        blueprint = new_blueprint;
        sim_update_collection_from_blueprint(&mut sim, &blueprint);

        // Next blueprint: Add an (updated) internal DNS zone back

        println!(
            "Updating internal DNS {i} of {INTERNAL_DNS_REDUNDANCY} (add)"
        );
        let new_blueprint = sim.run_planner().expect("planning succeeded");
        {
            let summary = new_blueprint.diff_since_blueprint(&blueprint);
            assert_eq!(summary.total_zones_added(), 1);
            assert_eq!(summary.total_zones_removed(), 0);
            assert_eq!(summary.total_zones_modified(), 1);
        }
        blueprint = new_blueprint;
        sim_update_collection_from_blueprint(&mut sim, &blueprint);

        assert_eq!(
            blueprint
                .in_service_zones()
                .filter(|(_, z)| is_old_internal_dns(z))
                .count(),
            INTERNAL_DNS_REDUNDANCY - i
        );
        assert_eq!(
            blueprint
                .in_service_zones()
                .filter(|(_, z)| is_up_to_date_internal_dns(z))
                .count(),
            i
        );
    }

    // Validate that we have no further changes to make, once all Internal
    // DNS zones have been updated.
    sim.inventory_edit_latest_raw("valid status", |collection| {
        collection.internal_dns_generation_status =
            create_valid_looking_status(&blueprint);
        Ok(())
    })
    .unwrap();
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    // Validate that we do not flip back to the 0.0.1 artifact after
    // performing the update.
    sim.inventory_edit_latest_raw("empty status", |collection| {
        collection.internal_dns_generation_status = IdOrdMap::new();
        Ok(())
    })
    .unwrap();
    sim_assert_planning_makes_no_changes(
        &mut sim,
        AssertPlanningMakesNoChangesMode::InputUnchanged,
    );

    logctx.cleanup_successful();
}

/// Ensure that planning to update all zones terminates.
#[test]
fn test_update_all_zones() {
    static TEST_NAME: &str = "update_all_zones";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // All zones should be sourced from the 0.0.1 repo by default.
    assert!(blueprint1.in_service_zones().all(|(_, z)| matches!(
        &z.image_source,
        BlueprintZoneImageSource::Artifact { version, hash: _ }
            if version == &BlueprintArtifactVersion::Available {
                version: ArtifactVersion::new_const("0.0.1")
            }
    )));

    // Manually specify a TUF repo with fake images for all zones.
    // Only the name and kind of the artifacts matter.
    let which = WhichVersion::InitialSystemVersion;
    let version = which.version();
    let fake_hash = ArtifactHash([0; 32]);
    let image_source = BlueprintZoneImageSource::Artifact {
        version: BlueprintArtifactVersion::Available {
            version: version.clone(),
        },
        hash: fake_hash,
    };
    // We use generation 2 to represent the first generation with a TUF repo
    // attached.
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts: create_artifacts_for_version(which),
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });

    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    /// Expected number of planner iterations required to converge.
    /// If incidental planner work changes this value occasionally,
    /// that's fine; but if we find we're changing it all the time,
    /// we should probably drop it and keep just the maximum below.
    const EXP_PLANNING_ITERATIONS: usize = 57;

    /// Planning must not take more than this number of iterations.
    const MAX_PLANNING_ITERATIONS: usize = 100;
    assert!(EXP_PLANNING_ITERATIONS < MAX_PLANNING_ITERATIONS);

    let mut parent = blueprint1;
    for i in 2..=MAX_PLANNING_ITERATIONS {
        sim_update_collection_from_blueprint(&mut sim, &parent);

        let blueprint = sim.run_planner().expect("planning succeeded");

        let BlueprintSource::Planner(report) = &blueprint.source else {
            panic!("unexpected source: {:?}", blueprint.source);
        };
        eprintln!("{report}\n");
        // TODO: more report testing

        {
            let summary = blueprint.diff_since_blueprint(&parent);
            if summary.total_zones_added() == 0
                && summary.total_zones_removed() == 0
                && summary.total_zones_modified() == 0
                && summary.before.nexus_generation
                    == summary.after.nexus_generation
                // We update all measurements before touching zones
                && summary.total_measurements_added() == 0
                && summary.total_measurements_removed() == 0
            {
                assert!(
                    blueprint
                        .in_service_zones()
                        .all(|(_, zone)| zone.image_source == image_source),
                    "failed to update all zones"
                );

                assert_eq!(
                    i, EXP_PLANNING_ITERATIONS,
                    "expected {EXP_PLANNING_ITERATIONS} iterations \
                     but converged in {i}"
                );
                println!("planning converged after {i} iterations");

                logctx.cleanup_successful();
                return;
            }
        }
        parent = blueprint;
    }
}

#[test]
fn test_simple_measurements() {
    static TEST_NAME: &str = "simple_measurement";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    //
    //
    // Manually specify a TUF repo with fake images for all zones.
    // Only the name and kind of the artifacts matter.
    let version = ArtifactVersion::new_static("2.0.0-freeform")
        .expect("can't parse artifact version");
    let fake_hash = ArtifactHash([0; 32]);
    // We use generation 2 to represent the first generation with a TUF repo
    // attached.
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts: create_measurement_artifacts_at_version(
            &version,
            MEASUREMENT_HASH1,
        ),
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });

    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    /// This should converge after one
    const EXP_PLANNING_ITERATIONS: usize = 3;

    /// Planning must not take more than this number of iterations.
    const MAX_PLANNING_ITERATIONS: usize = 100;
    assert!(EXP_PLANNING_ITERATIONS < MAX_PLANNING_ITERATIONS);

    let mut parent = blueprint1;
    for i in 2..=MAX_PLANNING_ITERATIONS {
        sim_update_collection_from_blueprint(&mut sim, &parent);

        let blueprint = sim.run_planner().expect("planning succeeded");
        let BlueprintSource::Planner(_report) = &blueprint.source else {
            panic!("unexpected source: {:?}", blueprint.source);
        };
        {
            let summary = &blueprint.diff_since_blueprint(&parent);

            if summary.total_measurements_added() == 0
                && summary.total_measurements_removed() == 0
            {
                assert_eq!(
                    i, EXP_PLANNING_ITERATIONS,
                    "expected {EXP_PLANNING_ITERATIONS} iterations but converged in {i}"
                );
                let (_, sled_config) =
                    blueprint.sleds.first_key_value().unwrap();
                // We start at 2, our measurement change puts us to 3 and then
                // the final step to check for nothing added nohting removed should be
                // 4 because we plan a zone update
                assert_eq!(
                    sled_config.sled_agent_generation,
                    SledConfigGeneration::from_u32(4)
                );
                println!("converted after {i} iterations");
                logctx.cleanup_successful();
                return;
            }
        }
        parent = blueprint;
    }
    panic!("did not converge after {MAX_PLANNING_ITERATIONS} iterations");
}

#[test]
fn test_multiple_measurements() {
    static TEST_NAME: &str = "multiple_measurement";
    let logctx = test_setup_log(TEST_NAME);

    // Use our example system.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| builder.with_target_release_0_0_1())
        .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Manually specify a TUF repo with fake images for all zones.
    // Only the name and kind of the artifacts matter.
    let version = ArtifactVersion::new_static("2.0.0-freeform")
        .expect("can't parse artifact version");
    let fake_hash = ArtifactHash([0; 32]);
    // We use generation 2 to represent the first generation with a TUF repo
    // attached.
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts: create_measurement_artifacts_at_version(
            &version,
            MEASUREMENT_HASH1,
        ),
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });

    let mut artifacts = BTreeSet::new();

    // From our first upgrade repo
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("0.0.1").unwrap(),
        },
        hash: ArtifactHash(hex_literal::hex!(
            "b0db8f64463a377a302082c5752056ee191adf904daa625d38a2094059f55248"
        )),
    });
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("0.0.1").unwrap(),
        },
        hash: ArtifactHash(hex_literal::hex!(
            "dbea4039b6ed82dbdd8d794d398a5c647ffa6991bd7d063702c2acbc7a0b90c7"
        )),
    });
    // From our new repo
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("2.0.0-freeform").unwrap(),
        },
        hash: MEASUREMENT_HASH1,
    });
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("2.0.0-freeform").unwrap(),
        },
        hash: MEASUREMENT_HASH_ALWAYS,
    });

    let artifacts = BlueprintArtifactMeasurements::new(artifacts).unwrap();

    let all_measurements = BlueprintMeasurements::Artifacts { artifacts };

    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    /// This should converge after one
    const EXP_PLANNING_ITERATIONS: usize = 3;

    /// Planning must not take more than this number of iterations.
    const MAX_PLANNING_ITERATIONS: usize = 100;
    assert!(EXP_PLANNING_ITERATIONS < MAX_PLANNING_ITERATIONS);

    let mut timeout = true;
    let mut parent = blueprint1;
    for i in 2..=MAX_PLANNING_ITERATIONS {
        sim_update_collection_from_blueprint(&mut sim, &parent);

        let blueprint = sim.run_planner().expect("planning succeeded");
        let BlueprintSource::Planner(_report) = &blueprint.source else {
            panic!("unexpected source: {:?}", blueprint.source);
        };
        {
            let summary = &blueprint.diff_since_blueprint(&parent);
            if summary.total_measurements_added() == 0
                && summary.total_measurements_removed() == 0
            {
                assert_eq!(
                    i, EXP_PLANNING_ITERATIONS,
                    "expected {EXP_PLANNING_ITERATIONS} iterations but converged in {i}"
                );

                for (_, s) in blueprint.active_sled_configs() {
                    if s.measurements != all_measurements {
                        panic!(
                            "measurement differences expected:\n{} found:\n{}",
                            all_measurements, s.measurements
                        )
                    }
                }
                timeout = false;
                println!("converted after {i} iterations");
                break;
            }
        }
        parent = blueprint;
    }
    if timeout {
        panic!("did not converge after {MAX_PLANNING_ITERATIONS} iterations");
    }

    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Manually specify a TUF repo with fake images for all zones.
    // Only the name and kind of the artifacts matter.
    let version = ArtifactVersion::new_static("3.0.0-freeform")
        .expect("can't parse artifact version");
    let fake_hash = ArtifactHash([1; 32]);
    // We use generation 2 to represent the first generation with a TUF repo
    // attached.
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts: create_measurement_artifacts_at_version(
            &version,
            MEASUREMENT_HASH2,
        ),
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: fake_hash,
        file_name: String::new(),
    });

    sim.change_description("set new target release again", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    let mut artifacts = BTreeSet::new();

    // From our generated zone artifacts
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("0.0.1").unwrap(),
        },
        hash: ArtifactHash(hex_literal::hex!(
            "b0db8f64463a377a302082c5752056ee191adf904daa625d38a2094059f55248"
        )),
    });
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("0.0.1").unwrap(),
        },
        hash: ArtifactHash(hex_literal::hex!(
            "dbea4039b6ed82dbdd8d794d398a5c647ffa6991bd7d063702c2acbc7a0b90c7"
        )),
    });

    // From our previous repo
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("2.0.0-freeform").unwrap(),
        },
        hash: MEASUREMENT_HASH1,
    });
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("2.0.0-freeform").unwrap(),
        },
        hash: MEASUREMENT_HASH_ALWAYS,
    });

    // From our new repo
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("3.0.0-freeform").unwrap(),
        },
        hash: MEASUREMENT_HASH2,
    });
    artifacts.insert(BlueprintSingleMeasurement {
        version: BlueprintArtifactVersion::Available {
            version: ArtifactVersion::new_static("3.0.0-freeform").unwrap(),
        },
        hash: MEASUREMENT_HASH_ALWAYS,
    });

    let artifacts = BlueprintArtifactMeasurements::new(artifacts).unwrap();

    let all_measurements = BlueprintMeasurements::Artifacts { artifacts };

    let mut parent = blueprint1;
    for i in 2..=MAX_PLANNING_ITERATIONS {
        sim_update_collection_from_blueprint(&mut sim, &parent);

        let blueprint = sim.run_planner().expect("planning succeeded");
        let BlueprintSource::Planner(_report) = &blueprint.source else {
            panic!("unexpected source: {:?}", blueprint.source);
        };
        {
            let summary = &blueprint.diff_since_blueprint(&parent);
            if summary.total_measurements_added() == 0
                && summary.total_measurements_removed() == 0
            {
                assert_eq!(
                    i, EXP_PLANNING_ITERATIONS,
                    "expected {EXP_PLANNING_ITERATIONS} iterations but converged in {i}"
                );
                println!("converted after {i} iterations");
                for (_, s) in blueprint.active_sled_configs() {
                    if s.measurements != all_measurements {
                        panic!(
                            "measurement differences expected:\n{} found:\n{}",
                            all_measurements, s.measurements
                        )
                    }
                }
                logctx.cleanup_successful();
                return;
            }
        }
        parent = blueprint;
    }

    panic!("did not converge after {MAX_PLANNING_ITERATIONS} iterations");
}

/// Maps a `ZoneKind` to its deployment unit name.
fn zone_kind_to_deployment_unit(kind: ZoneKind) -> DeploymentUnitName {
    let s = match kind {
        ZoneKind::BoundaryNtp | ZoneKind::InternalNtp => "NTP",
        ZoneKind::Clickhouse
        | ZoneKind::ClickhouseKeeper
        | ZoneKind::ClickhouseServer => "ClickHouse",
        ZoneKind::CockroachDb => "Cockroach",
        ZoneKind::Crucible => "Crucible",
        ZoneKind::CruciblePantry => "Crucible Pantry",
        ZoneKind::ExternalDns | ZoneKind::InternalDns => "DNS Server",
        ZoneKind::Nexus => "Nexus",
        ZoneKind::Oximeter => "Oximeter",
    };
    DeploymentUnitName::from(s)
}

/// Deployment units used by
/// `test_zone_update_ordering_respects_dependency_dag`.
///
/// These correspond to deployment units defined in the `ls-apis` API
/// manifest. See the README for that tool for more information.
#[derive(Debug)]
struct UpdateDeploymentUnits {
    /// Units known to correspond to a zone kind, and expected to be part of the
    /// update trace. This map is derived from `zone_kind_to_deployment_unit`
    /// above.
    zone_based: BTreeSet<DeploymentUnitName>,
    /// Units present in the DAG but expected not to appear in the update
    /// trace. Currently this is just Installinator, which is only part of
    /// the recovery flow.
    expected_not_in_trace: BTreeSet<DeploymentUnitName>,
    /// The Host OS unit, which is managed by MGS rather than being zone-based.
    host_os: DeploymentUnitName,
    /// The edges of the deployment unit dependency DAG, against which the
    /// observed update trace is checked.
    edges: BTreeSet<DagEdge>,
}

impl UpdateDeploymentUnits {
    fn new(dag: DagEdgesFile, dag_path: &Utf8Path) -> Self {
        // Units that appear in the DAG edges as either a consumer or a
        // producer.
        let in_dag: BTreeSet<_> =
            dag.edges.iter().flat_map(|e| [&e.consumer, &e.producer]).collect();

        let zone_based: BTreeSet<_> =
            ZoneKind::iter().map(zone_kind_to_deployment_unit).collect();

        let expected_not_in_trace: BTreeSet<_> =
            [DeploymentUnitName::from("Installinator")].into_iter().collect();

        let host_os = DeploymentUnitName::from("Host OS");

        // The goal of these assertions is to check for typos or other mistakes
        // while defining these sets. This is all quite complicated, and typos
        // are easy to make, so we do a bunch of smoke checks as part of the
        // update test.
        //
        // * The host OS unit must appear in the DAG.
        assert!(
            in_dag.contains(&host_os),
            "expected to find deployment unit {host_os:?} in deployment \
             unit DAG ({dag_path}) (did the name of this deployment unit \
             change?)"
        );
        // * The units that are expected to not be in the trace must still be in
        //   the DAG.
        for unit in &expected_not_in_trace {
            assert!(
                in_dag.contains(unit),
                "expected to find deployment unit {unit:?} in deployment \
                 unit DAG ({dag_path}) (did the name of this deployment \
                 unit change?)"
            );
        }
        // * Every zone-based unit must either be in the DAG or have no
        //   server-side APIs. This catches typos in
        //   `zone_kind_to_deployment_unit`'s string literals.
        for unit in &zone_based {
            assert!(
                in_dag.contains(unit)
                    || dag.units_without_server_side_apis.contains(unit),
                "zone_kind_to_deployment_unit produced {unit:?}, which does \
                 not appear in the deployment unit DAG nor as a unit without \
                 server-side APIs ({dag_path}) — is the ID correct?"
            );
        }

        Self { zone_based, expected_not_in_trace, host_os, edges: dag.edges }
    }

    /// Verify that an observed update trace is consistent with the DAG.
    ///
    /// Specifically:
    ///
    /// * Every zone-based unit must have been exercised and reached the
    ///   target image.
    /// * The host OS unit must have been exercised and completed.
    /// * For every DAG edge, the consumer must not have started updating
    ///   before the producer finished. Edges referencing units this test
    ///   doesn't track (i.e., `expected_not_in_trace`) are skipped.
    ///
    /// Panics with a detailed message on the first hard failure or if any
    /// ordering violations are found.
    fn assert_trace_satisfies_dag(
        &self,
        trace: &BTreeMap<DeploymentUnitName, UnitTrace>,
    ) {
        // Every zone-based unit must be present in the trace.
        //
        // Most of the time, this catches cases where the example system isn't
        // complete, i.e. that a particular zone kind is missing from the
        // example system.
        //
        // This also captures the case where the example system *did* have a
        // deployment unit, but for whatever reason we never issued any updates
        // for it.
        for unit in &self.zone_based {
            let p = trace.get(unit).unwrap_or_else(|| {
                panic!(
                    "deployment unit {unit:?} is zone-based but was never \
                     updated — is it missing from the example system?"
                )
            });
            assert!(
                p.all_at_target.is_some(),
                "deployment unit {unit:?} was updated (first activity at \
                 iteration {}) but never had all zones reach the target image",
                p.first_activity,
            );
        }

        {
            // The host OS unit must also be present in the trace.
            let p = trace.get(&self.host_os).unwrap_or_else(|| {
                panic!(
                    "host OS deployment unit was never updated — did the \
                     planner not issue any host OS updates?"
                )
            });
            assert!(
                p.all_at_target.is_some(),
                "host OS deployment unit was updated (first activity at \
                 iteration {}) but never completed all host OS updates",
                p.first_activity,
            );
        }

        println!("\ndeployment unit update activity:");
        for (unit, p) in trace {
            println!(
                "  {unit}: first_activity = {}, all_at_target = {:?}",
                p.first_activity, p.all_at_target,
            );
        }

        // Now that we've established completeness of the update, verify that
        // for each dependency between deployment units, the client did not
        // start getting updated until after all instances of the dependencies
        // were updated. (This is the meat of the test! The rest is mostly
        // ceremony to make sure the test itself is set up correctly.)
        let mut violations = Vec::new();
        for edge in &self.edges {
            let Some(consumer) = trace.get(&edge.consumer) else {
                if !self.expected_not_in_trace.contains(&edge.consumer) {
                    panic!(
                        "found a dependency between deployment units in \
                         api-manifest.toml, but a complete system update did \
                         not update deployment unit {:?}. This is surprising: \
                         is this a completely new kind of unit that isn't \
                         either a zone-based unit or the host OS unit?",
                        edge.consumer,
                    );
                }
                continue;
            };
            let Some(producer) = trace.get(&edge.producer) else {
                if !self.expected_not_in_trace.contains(&edge.producer) {
                    panic!(
                        "found a dependency between deployment units in \
                         api-manifest.toml, but a complete system update did \
                         not update deployment unit {:?}. This is surprising: \
                         is this a completely new kind of unit that isn't \
                         either a zone-based unit or the host OS unit?",
                        edge.producer,
                    );
                }
                continue;
            };

            let producer_done = match producer.all_at_target {
                Some(v) => v,
                None => panic!(
                    "producer {:?} has zones but never reached target",
                    edge.producer
                ),
            };

            if consumer.first_activity < producer_done {
                violations.push(format!(
                    "for the dependency from consumer {:?} to producer {:?}, \
                     the consumer started updating at iteration {}, \
                     but the producer was not fully updated until \
                     iteration {producer_done}",
                    edge.consumer, edge.producer, consumer.first_activity,
                ));
            }
        }

        if !violations.is_empty() {
            println!("\nDAG ordering violations:");
            for v in &violations {
                println!("  - {v}");
            }
            panic!(
                "zone update ordering violated the dependency DAG \
                 ({} violations)",
                violations.len()
            );
        }

        println!("\nall DAG ordering constraints satisfied");
    }
}

/// For each deployment unit, tracks the first iteration where the planner
/// touched any instance of it (whether to update or expunge it), and the first
/// iteration where all in-service instances reached the target image.
///
/// This gives us enough information to determine if any server-side-managed
/// ordering constraints were violated.
#[derive(Debug)]
struct UnitTrace {
    first_activity: usize,
    all_at_target: Option<usize>,
}

/// Verify that the planner's zone update ordering is a topological sort of the
/// deployment unit dependency DAG.
#[test]
fn test_zone_update_ordering_respects_dependency_dag() {
    static TEST_NAME: &str = "zone_update_ordering_respects_dependency_dag";
    let logctx = test_setup_log(TEST_NAME);

    // Read the metadata that gets produced by `ls-apis` about which deployment
    // units have components that depend on server-side-versioned APIs in other
    // deployment units. In the end, our goal is to verify that a real update
    // sequence is consistent with these dependencies.
    let dag_path = {
        let workspace_root =
            Utf8PathBuf::from(env::var("NEXTEST_WORKSPACE_ROOT").expect(
                "NEXTEST_WORKSPACE_ROOT must be set \
                 (use cargo nextest run)",
            ));
        workspace_root.join(OMICRON_LS_APIS_PATH).join(DEPLOYMENT_UNIT_DAG_PATH)
    };
    let dag_contents = std::fs::read_to_string(&dag_path)
        .unwrap_or_else(|e| panic!("read {dag_path}: {e}"));
    let dag: DagEdgesFile =
        toml::from_str(&dag_contents).expect("parsed deployment_unit_dag.toml");

    // Categorize the deployment units we'll be reasoning about. The
    // constructor verifies self-consistency between the DAG file and our
    // hardcoded categorization of each unit.
    let units = UpdateDeploymentUnits::new(dag, &dag_path);

    // Set up the example system with all zone types represented.
    let mut sim = ReconfiguratorCliTestState::new(TEST_NAME, &logctx.log);
    sim.load_example_customized(|builder| {
        builder.all_zone_types()?.with_target_release_0_0_1()
    })
    .expect("loaded example system");
    let blueprint1 = sim.assert_latest_blueprint_is_blippy_clean();

    // Ensure the simulator is set to evacuate sleds.
    sim.change_description("set planner config to evacuate sleds", |desc| {
        desc.set_planner_config(PlannerConfig {
            sled_update_reboot_policy: SledUpdateRebootPolicy::Evacuate,
            disruption_policy: ReconfiguratorDisruptionPolicy::default(),
        });
        Ok(())
    })
    .unwrap();

    // In order to walk through a complete update of the example system, we need
    // to first assemble metadata for a target release that we're updating to.
    // We use made-up version strings and artifact hashes.
    let which = WhichVersion::UpdatedHostOsAndZones;
    let version = which.version();
    let (host_phase_1_hash, host_phase_2_hash) = which.host_phase_hashes();
    let target_image_source = BlueprintZoneImageSource::Artifact {
        version: BlueprintArtifactVersion::Available {
            version: version.clone(),
        },
        hash: which.zone_artifact_hash(),
    };
    // The TUF repo's overall hash doesn't matter for this test.
    let repo_hash = ArtifactHash([0; 32]);
    let description = TargetReleaseDescription::TufRepo(TufRepoDescription {
        artifacts: create_artifacts_for_version(which),
        metadata: BTreeMap::new(),
        system_version: Version::new(1, 0, 0),
        hash: repo_hash,
        file_name: String::new(),
    });

    sim.change_description("set new target release", |desc| {
        desc.set_target_release(description);
        Ok(())
    })
    .unwrap();

    let mut trace: BTreeMap<DeploymentUnitName, UnitTrace> = BTreeMap::new();

    /// The maximum number of iterations of the planner before we give up,
    /// assuming it must be in an infinite loop.
    const MAX_PLANNING_ITERATIONS: usize = 200;

    // Next, walk through a complete system update by running the planner in a
    // loop and updating the example system each time to reflect the change that
    // the planner made. Along the way, for each deployment unit, track the
    // first iteration where the planner made a change.
    let mut parent = blueprint1;
    let mut i = 0;
    let final_blueprint = loop {
        i += 1;
        assert!(
            i <= MAX_PLANNING_ITERATIONS,
            "did not converge after {MAX_PLANNING_ITERATIONS} iterations",
        );

        sim_update_collection_from_blueprint(&mut sim, &parent);

        let blueprint = sim.run_planner().expect("planning succeeded");

        let BlueprintSource::Planner(report) = &blueprint.source else {
            panic!("unexpected source: {:?}", blueprint.source);
        };

        // Track any pending host OS updates and simulate their completion.
        if sim_complete_pending_host_os_updates(
            &mut sim,
            &blueprint,
            host_phase_1_hash,
            host_phase_2_hash,
        ) {
            match trace.entry(units.host_os.clone()) {
                std::collections::btree_map::Entry::Occupied(e) => {
                    assert_eq!(
                        e.get().all_at_target,
                        None,
                        "sim_complete_pending_host_os_updates should not \
                         have performed updates after all_at_target is \
                         set to Some (i.e., the host OS update is \
                         believed to be complete)"
                    );
                }
                std::collections::btree_map::Entry::Vacant(e) => {
                    // First time seeing the host OS unit: insert it with a
                    // pending update.
                    e.insert(UnitTrace {
                        first_activity: i,
                        all_at_target: None,
                    });
                }
            };
        } else if let Some(p) = trace.get_mut(&units.host_os) {
            // No pending host OS updates and we've previously seen activity. We
            // might be done, but also need to check for any evacuating sleds -
            // a sled still marked as evacuating will get an update in a future
            // planning pass.
            let any_sled_evacuating = blueprint.sleds.values().any(|sled| {
                !sled.update_disposition.kind.is_available_for_provisioning()
            });
            if p.all_at_target.is_none() && !any_sled_evacuating {
                p.all_at_target = Some(i);
            }
        }

        // Record the first iteration with any zone activity per deployment
        // unit.
        let zone_updates = &report.zone_updates;
        let modified_zones = zone_updates
            .updated_zones
            .values()
            .chain(zone_updates.expunged_zones.values())
            .flatten();
        for z in modified_zones {
            let unit = zone_kind_to_deployment_unit(z.kind);
            match trace.entry(unit) {
                std::collections::btree_map::Entry::Occupied(e) => {
                    assert_eq!(
                        e.get().all_at_target,
                        None,
                        "attempted to update a zone after all_at_target \
                             is set to Some (i.e., the update is complete)"
                    );
                }
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(UnitTrace {
                        first_activity: i,
                        all_at_target: None,
                    });
                }
            }
        }

        // Check which deployment units have all their in-service zones at the
        // target image in this blueprint.
        let mut zones_by_unit: BTreeMap<
            DeploymentUnitName,
            Vec<&BlueprintZoneConfig>,
        > = BTreeMap::new();
        for (_, zone) in blueprint.in_service_zones() {
            let unit = zone_kind_to_deployment_unit(zone.zone_type.kind());
            zones_by_unit.entry(unit).or_default().push(zone);
        }
        for (unit, zones) in &zones_by_unit {
            if let Some(p) = trace.get_mut(unit) {
                if p.all_at_target.is_none()
                    && zones
                        .iter()
                        .all(|z| z.image_source == target_image_source)
                {
                    p.all_at_target = Some(i);
                }
            }
        }

        // Check whether the update has converged.
        //
        // Update convergence consists of two properties:
        //
        // 1. The blueprint (i.e., the desired state for most of it, as
        //    well as the list of pending MGS updates which is an
        //    exception to the desired-state model) has no changes
        //    compared to the parent.
        // 2. There are no pending MGS updates.
        //
        // We only check property 1 here and move property 2 to be a
        // postcondition below. Why is that okay? Consider the situation
        // in which property 1 is satisfied but property 2 is not (i.e.,
        // the reconfigurator is no longer making forward progress, but
        // there are still pending MGS updates). This is a bug, and we
        // must fail the test if it occurs! That could be done in one of
        // two ways:
        //
        // A. Treat the update as not having completed, and wait until
        //    MAX_PLANNING_ITERATIONS before failing the test.
        // B. Treat the update as having stalled out, and fail the test
        //    as a postcondition.
        //
        // We're choosing option B here partly because it produces better
        // error messages (we no longer exhaust out
        // MAX_PLANNING_ITERATIONS before failing), and partly because we
        // don't have to define a more complex notion of "update is
        // ongoing".
        let has_changes = blueprint.diff_since_blueprint(&parent).has_changes();
        if !has_changes {
            println!("planning converged after {i} iterations");
            break blueprint;
        }

        parent = blueprint;
    };

    // Every in-service zone in the final blueprint should be at the target
    // image.
    let not_at_target: Vec<_> = final_blueprint
        .in_service_zones()
        .filter(|(_, zone)| zone.image_source != target_image_source)
        .map(|(sled, zone)| {
            format!(
                "  sled {sled}: zone {} ({:?}), image_source: {}",
                zone.id,
                zone.zone_type.kind(),
                zone.image_source,
            )
        })
        .collect();
    if !not_at_target.is_empty() {
        panic!(
            "diff summary claims convergence, but {} zones are not at \
             target:\n{}",
            not_at_target.len(),
            not_at_target.join("\n"),
        );
    }

    // Verify that all pending MGS updates have been processed.
    assert_eq!(
        final_blueprint.pending_mgs_updates,
        PendingMgsUpdates::new(),
        "after the blueprint stopped changing, no pending MGS updates should \
         remain",
    );

    // Every sled that was evacuated for its host OS update should have been
    // restored to `Available`.
    let still_evacuating: Vec<_> = final_blueprint
        .sleds
        .iter()
        .filter(|(_, sled)| {
            !sled.update_disposition.kind.is_available_for_provisioning()
        })
        .map(|(sled_id, sled)| {
            format!("  sled {sled_id}: {}", sled.update_disposition)
        })
        .collect();
    assert!(
        still_evacuating.is_empty(),
        "after the blueprint stopped changing, no sleds should still be \
         evacuating:\n{}",
        still_evacuating.join("\n"),
    );

    // Verify the trace against the DAG: every zone-based unit and host_os
    // converged, and every DAG edge respects temporal ordering.
    units.assert_trace_satisfies_dag(&trace);

    logctx.cleanup_successful();
}
