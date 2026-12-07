// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Integration tests for `wicket` SSH authentication endpoints.

use dropshot::test_util::ClientTestContext;
use http::StatusCode;
use nexus_lockstep_client::types::BlueprintTargetSet;
use nexus_test_utils::background::run_blueprint_executor;
use nexus_test_utils::background::run_blueprint_loader;
use nexus_test_utils::background::run_blueprint_planner;
use nexus_test_utils::background::run_inventory_collection;
use nexus_test_utils::background::run_inventory_loader;
use nexus_test_utils::resource_helpers::object_create;
use nexus_test_utils::resource_helpers::object_create_error;
use nexus_test_utils::resource_helpers::object_get;
use nexus_test_utils::resource_helpers::object_get_error;
use nexus_test_utils_macros::nexus_test;
use nexus_types::deployment::ReconfiguratorConfig;
use nexus_types::deployment::ReconfiguratorConfigParam;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuth;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthCreate;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthKind;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthStatus;
use nexus_types::external_api::wicket_ssh_auth::WicketSshAuthStatusSledLatest;
use nexus_types::external_api::wicket_ssh_auth::WicketSshKey;
use omicron_generation_kinds::WicketSshAuthGeneration;
use omicron_test_utils::dev::poll::CondCheckError;
use omicron_test_utils::dev::poll::wait_for_condition;
use omicron_uuid_kinds::SledUuid;
use std::collections::BTreeMap;
use std::time::Duration;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

const URL: &str = "/v1/system/wicket/ssh-auth";
const STATUS_URL: &str = "/v1/system/wicket/ssh-auth/status";

// Public keys generated via `ssh-keygen -t ed25519 -N '' -C ''`; the private
// keys were discarded.
const KEY_1: &str = "ssh-ed25519 \
    AAAAC3NzaC1lZDI1NTE5AAAAICwsTCxE5MlxdZcgkvr5J18hQ7ZYIp8UXyozCdsmT9aV";
const KEY_2: &str = "ssh-ed25519 \
    AAAAC3NzaC1lZDI1NTE5AAAAIDGiUgLjX0nF+WGTZ/gR7yvKe2k6TMYLhOoIISEPBRtm";

fn generation_url(generation: &str) -> String {
    format!("{URL}?generation={generation}")
}

// Build a `public_keys` create request from `(key, description)` pairs.
fn public_keys(keys: &[(&str, &str)]) -> WicketSshAuthCreate {
    WicketSshAuthCreate {
        description: "test setting".to_string(),
        kind: WicketSshAuthKind::PublicKeys {
            authorized_keys: keys
                .iter()
                .map(|(key, description)| WicketSshKey {
                    public_key: key.to_string(),
                    description: description.to_string(),
                })
                .collect(),
            allow_support_keys: false,
        },
    }
}

#[nexus_test]
async fn test_wicket_ssh_auth_create_and_view(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;
    let gen1 = WicketSshAuthGeneration::new();
    let gen2 = gen1.next();

    // We start with the initial setting: generation 1, unauthenticated.
    let initial: WicketSshAuth = object_get(client, URL).await;
    assert_eq!(initial.generation, gen1);
    assert_eq!(initial.kind, WicketSshAuthKind::Unauthenticated);

    // Create a new setting with a couple of keys. We submit the keys out of
    // order and with some extra junk that should be normalized away.
    let messy_key_2 = format!("# a comment\n{KEY_2}\n");
    let created: WicketSshAuth = object_create(
        client,
        URL,
        &public_keys(&[(&messy_key_2, "second key"), (KEY_1, "first key")]),
    )
    .await;
    assert_eq!(created.generation, gen2);
    assert_eq!(created.description, "test setting");
    assert!(created.time_created > initial.time_created);
    let WicketSshAuthKind::PublicKeys { authorized_keys, allow_support_keys } =
        &created.kind
    else {
        panic!("unexpected kind: {:?}", created.kind);
    };
    assert!(!allow_support_keys);
    let mut authorized_keys = authorized_keys.clone();
    authorized_keys.sort_by(|a, b| a.description.cmp(&b.description));
    assert_eq!(
        authorized_keys,
        vec![
            WicketSshKey {
                public_key: KEY_1.to_string(),
                description: "first key".to_string(),
            },
            WicketSshKey {
                public_key: KEY_2.to_string(),
                description: "second key".to_string(),
            },
        ],
    );

    // The new setting is now the latest, and can also be fetched by
    // generation; both should exactly match what the create returned.
    let latest: WicketSshAuth = object_get(client, URL).await;
    assert_eq!(latest, created);
    let by_generation: WicketSshAuth =
        object_get(client, &generation_url("2")).await;
    assert_eq!(by_generation, created);

    // The initial setting is still available by generation.
    let by_generation: WicketSshAuth =
        object_get(client, &generation_url("1")).await;
    assert_eq!(by_generation, initial);

    // Nonexistent and unparseable generations fail cleanly.
    let err =
        object_get_error(client, &generation_url("99"), StatusCode::NOT_FOUND)
            .await;
    assert!(
        err.message.contains("generation 99 does not exist"),
        "unexpected error message: {}",
        err.message
    );
    object_get_error(client, &generation_url("abc"), StatusCode::BAD_REQUEST)
        .await;

    // Invalid requests are rejected with a useful message.
    let with_options = format!("no-pty {KEY_1} comment");
    let too_many_keys = (0..33)
        .map(|i| (format!("{KEY_1} key-{i}"), "one of many"))
        .collect::<Vec<_>>();
    let too_many_keys = too_many_keys
        .iter()
        .map(|(key, description)| (key.as_str(), *description))
        .collect::<Vec<_>>();
    let bad_requests: &[(&str, WicketSshAuthCreate, &str)] = &[
        (
            "key with options",
            public_keys(&[(&with_options, "bad")]),
            "contains options",
        ),
        (
            "unparseable key",
            public_keys(&[("not a key", "bad")]),
            "failed to parse key",
        ),
        ("empty key", public_keys(&[("", "bad")]), "SSH key cannot be empty"),
        (
            "duplicate keys",
            public_keys(&[(KEY_1, "one"), (KEY_2, "two"), (KEY_1, "one")]),
            "duplicate key",
        ),
        ("too many keys", public_keys(&too_many_keys), "limit is 32"),
    ];
    for (label, body, expected_err) in bad_requests {
        let error =
            object_create_error(client, URL, body, StatusCode::BAD_REQUEST)
                .await;
        assert_eq!(
            error.error_code.as_deref(),
            Some("InvalidValue"),
            "{label}: unexpected error: {error:?}"
        );
        assert!(
            error.message.contains(expected_err),
            "{label}: expected error containing {expected_err:?}, \
             got {:?}",
            error.message
        );
    }

    // None of the rejected requests should have created a new setting.
    let latest: WicketSshAuth = object_get(client, URL).await;
    assert_eq!(latest, created);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WicketStatusGenerations {
    configured: WicketSshAuthGeneration,
    persisted: Option<WicketSshAuthGeneration>,
}

impl WicketStatusGenerations {
    /// A [`WicketStatusGenerations`] where both the configured and persisted
    /// generation is exactly `generation`.
    fn exactly(generation: WicketSshAuthGeneration) -> Self {
        Self { configured: generation, persisted: Some(generation) }
    }
}

// Fetch the status and extract each sled's configured and persisted
// generations, asserting that the target generation matches `expected_target`.
//
// We discard the switch zone status; the simulated sled-agents never report
// anything other than `NoSwitchZone`. That also means the overall effective
// generation must be the oldest generation persisted by any sled; we assert
// that here, so it's checked every time a test fetches the status.
async fn fetch_persisted_generations(
    client: &ClientTestContext,
    expected_target: WicketSshAuthGeneration,
) -> BTreeMap<SledUuid, WicketStatusGenerations> {
    let status: WicketSshAuthStatus = object_get(client, STATUS_URL).await;
    assert_eq!(status.target_generation, expected_target);
    assert!(!status.sleds.is_empty(), "status should report on some sleds");
    let generations: BTreeMap<_, _> = status
        .sleds
        .iter()
        .map(|sled| match &sled.latest {
            WicketSshAuthStatusSledLatest::Known {
                persisted_generation,
                switch_zone_status: _,
            } => (
                sled.sled_id,
                WicketStatusGenerations {
                    configured: sled.configured_generation,
                    persisted: *persisted_generation,
                },
            ),
            WicketSshAuthStatusSledLatest::Unknown => {
                panic!(
                    "sled {} missing from inventory: {status:?}",
                    sled.sled_id
                )
            }
        })
        .collect();
    assert_eq!(
        generations.len(),
        status.sleds.len(),
        "status reported a sled more than once: {status:?}"
    );
    assert_eq!(
        Some(status.effective_generation),
        generations.values().filter_map(|sled| sled.persisted).min(),
        "unexpected effective generation: {status:?}"
    );
    generations
}

#[nexus_test]
async fn test_wicket_ssh_auth_status_propagation(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;
    let lockstep_client = &cptestctx.lockstep_client;
    let gen1 = WicketSshAuthGeneration::new();
    let gen2 = gen1.next();

    // The status endpoint needs both an inventory collection and the target
    // blueprint to have been loaded.
    cptestctx
        .wait_for_at_least_one_inventory_collection(Duration::from_secs(60))
        .await;
    run_blueprint_loader(lockstep_client).await;

    // Initially, every sled is configured with and has persisted the initial
    // setting.
    let generations = fetch_persisted_generations(client, gen1).await;
    for (_sled_id, sled_generations) in generations {
        assert_eq!(sled_generations, WicketStatusGenerations::exactly(gen1));
    }

    // Create a new setting. This activates the blueprint planner, but
    // automatic planning is disabled in tests by default, so the status
    // should report that there is a new current setting which has not yet been
    // configured for any sled.
    let created: WicketSshAuth = object_create(
        client,
        URL,
        &WicketSshAuthCreate {
            description: "test setting".to_string(),
            kind: WicketSshAuthKind::PublicKeys {
                authorized_keys: vec![],
                allow_support_keys: true,
            },
        },
    )
    .await;
    assert_eq!(created.generation, gen2);
    let generations = fetch_persisted_generations(client, gen2).await;
    for (_sled_id, sled_generations) in generations {
        assert_eq!(sled_generations, WicketStatusGenerations::exactly(gen1));
    }

    // Enable the planner.
    let nexus_client = cptestctx.lockstep_client();
    let config = nexus_client
        .reconfigurator_config_show_current()
        .await
        .expect("load initial reconfigurator config")
        .into_inner();
    nexus_client
        .reconfigurator_config_set(&ReconfiguratorConfigParam {
            version: config.version + 1,
            config: ReconfiguratorConfig {
                planner_enabled: true,
                ..config.config
            },
        })
        .await
        .expect("enable blueprint planner");

    // Wait for the planner to produce a blueprint that configures every sled
    // with the new setting.
    wait_for_condition(
        || async {
            // Proactively activate the planner and blueprint loader to cut down
            // on how much we have to retry here while waiting for these to
            // happen naturally.
            run_blueprint_planner(lockstep_client).await;
            run_blueprint_loader(lockstep_client).await;
            let generations = fetch_persisted_generations(client, gen2).await;
            if generations
                .values()
                .all(|generations| generations.configured == gen2)
            {
                Ok(())
            } else {
                Err(CondCheckError::<()>::NotYet { status: None })
            }
        },
        &Duration::from_secs(1),
        &Duration::from_secs(120),
    )
    .await
    .expect("planner should configure all sleds with the new setting");

    // Now wait for the new blueprint to be executed (sending the setting to
    // every sled-agent) and for an inventory collection to report that every
    // sled has persisted it. The target blueprint is disabled by default in
    // tests, so we have to enable it before the executor will do anything; we
    // do so inside the loop in case the planner makes another new blueprint
    // out from under us.
    wait_for_condition(
        || async {
            let target = nexus_client
                .blueprint_target_view()
                .await
                .expect("fetch target blueprint")
                .into_inner();
            if !target.enabled {
                if nexus_client
                    .blueprint_target_set_enabled(&BlueprintTargetSet {
                        target_id: target.target_id,
                        enabled: true,
                    })
                    .await
                    .is_err()
                {
                    return Err(CondCheckError::<()>::NotYet { status: None });
                }
            }
            run_blueprint_loader(lockstep_client).await;
            run_blueprint_executor(lockstep_client).await;
            run_inventory_collection(lockstep_client).await;
            run_inventory_loader(lockstep_client).await;
            let generations = fetch_persisted_generations(client, gen2).await;
            if generations.values().all(|sled_generations| {
                *sled_generations == WicketStatusGenerations::exactly(gen2)
            }) {
                Ok(())
            } else {
                Err(CondCheckError::<()>::NotYet { status: None })
            }
        },
        &Duration::from_secs(1),
        &Duration::from_secs(120),
    )
    .await
    .expect("all sleds should persist the new setting");
}
