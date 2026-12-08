// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Smoke tests against the API server
//!
//! This file defines a very basic set of tests against the API.
//! TODO-coverage add test for racks, sleds

use dropshot::HttpErrorResponseBody;
use dropshot::test_util::ClientTestContext;
use http::StatusCode;
use http::method::Method;
use nexus_types::external_api::project;
use nexus_types::external_api::project::Project;
use nexus_types::external_api::system;
use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::external::IdentityMetadataUpdateParams;
use omicron_common::api::external::Name;
use serde::Serialize;
use uuid::Uuid;

use nexus_test_interface::NexusServer;
use nexus_test_utils::ControlPlaneBuilder;
use nexus_test_utils::http_testing::AuthnMode;
use nexus_test_utils::http_testing::NexusRequest;
use nexus_test_utils::http_testing::RequestBuilder;
use nexus_test_utils::resource_helpers::create_project;
use nexus_test_utils::resource_helpers::project_get;
use nexus_test_utils::resource_helpers::projects_list;
use nexus_test_utils_macros::nexus_test;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

#[nexus_test]
async fn test_basic_failures(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    struct TestCase<'a> {
        method: http::Method,
        uri: &'a str,
        expected_code: http::StatusCode,
        expected_error: &'a str,
        body: Option<String>,
    }

    let test_cases = vec![
        // Error case: GET /nonexistent (a path with no route at all)
        TestCase {
            method: Method::GET,
            uri: "/nonexistent",
            expected_code: StatusCode::NOT_FOUND,
            expected_error: "Not Found",
            body: None,
        },
        // Error case: a possible value that does not exist inside a collection
        // that does exist) from an authorized user results in a 404.
        TestCase {
            method: Method::GET,
            uri: "/v1/projects/nonexistent",
            expected_code: StatusCode::NOT_FOUND,
            expected_error: "not found: project with name \"nonexistent\"",
            body: None,
        },
        // TODO-correctness is 400 the right error code here or is 404 more
        // appropriate?
        TestCase {
            method: Method::GET,
            uri: "/v1/projects/-invalid-name",
            expected_code: StatusCode::BAD_REQUEST,
            expected_error: "bad parameter in URL path: data did not match any variant of untagged enum NameOrId",
            body: None,
        },
        TestCase {
            method: Method::PUT,
            uri: "/v1/projects",
            expected_code: StatusCode::METHOD_NOT_ALLOWED,
            expected_error: "Method Not Allowed",
            body: None,
        },
        TestCase {
            method: Method::DELETE,
            uri: "/v1/projects",
            expected_code: StatusCode::METHOD_NOT_ALLOWED,
            expected_error: "Method Not Allowed",
            body: None,
        },
        // Error case: list instances in a nonexistent project
        TestCase {
            method: Method::GET,
            uri: "/v1/instances?project=nonexistent",
            expected_code: StatusCode::NOT_FOUND,
            expected_error: "not found: project with name \"nonexistent\"",
            body: Some("".into()),
        },
        // Error case: fetch an instance in a nonexistent project
        TestCase {
            method: Method::GET,
            uri: "/v1/instances/my-instance?project=nonexistent",
            expected_code: StatusCode::NOT_FOUND,
            expected_error: "not found: project with name \"nonexistent\"",
            body: Some("".into()),
        },
        // Error case: fetch an instance with an invalid name
        TestCase {
            method: Method::GET,
            uri: "/v1/instances/my_instance?project=nonexistent",
            expected_code: StatusCode::BAD_REQUEST,
            expected_error: "bad parameter in URL path: data did not match any variant of untagged enum NameOrId",
            body: Some("".into()),
        },
        // Error case: delete an instance with an invalid name
        TestCase {
            method: Method::DELETE,
            uri: "/v1/instances/my_instance?project=nonexistent",
            expected_code: StatusCode::BAD_REQUEST,
            expected_error: "bad parameter in URL path: data did not match any variant of untagged enum NameOrId",
            body: Some("".into()),
        },
    ];

    for test_case in test_cases {
        let error: HttpErrorResponseBody = if let Some(body) = test_case.body {
            NexusRequest::expect_failure_with_body(
                client,
                test_case.expected_code,
                test_case.method,
                test_case.uri,
                &body,
            )
        } else {
            NexusRequest::expect_failure(
                client,
                test_case.expected_code,
                test_case.method,
                test_case.uri,
            )
        }
        .authn_as(AuthnMode::PrivilegedUser)
        .execute_and_parse_unwrap()
        .await;

        assert_eq!(test_case.expected_error, error.message);
    }
}

#[nexus_test]
async fn test_projects_basic(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    let projects_url = "/v1/projects";

    // Verify that there are no projects to begin with.
    let projects = projects_list(&client, &projects_url, "", None).await;
    assert_eq!(0, projects.len());

    // Create three projects used by the rest of this test.
    let projects_to_create = vec!["simproject1", "simproject2", "simproject3"];
    let new_project_ids = {
        let mut project_ids: Vec<Uuid> = Vec::new();
        for project_name in projects_to_create {
            let new_project: Project = NexusRequest::objects_post(
                client,
                projects_url,
                &project::ProjectCreate {
                    identity: IdentityMetadataCreateParams {
                        name: project_name.parse().unwrap(),
                        description: String::from(
                            "<auto-generated by test suite>",
                        ),
                    },
                    defaults: None,
                },
            )
            .authn_as(AuthnMode::PrivilegedUser)
            .execute()
            .await
            .expect("failed to make request")
            .parsed_body()
            .unwrap();
            assert_eq!(new_project.identity.name.as_str(), project_name);
            assert_eq!(
                new_project.identity.description,
                String::from("<auto-generated by test suite>")
            );
            project_ids.push(new_project.identity.id);
        }

        project_ids
    };

    // Error case: GET a path that does not exist beneath a resource that does
    // exist
    let error = client
        .make_request_error(
            Method::GET,
            "/v1/projects/nonexistent/nonexistent",
            StatusCode::NOT_FOUND,
        )
        .await;
    assert_eq!("Not Found", error.message);

    // Basic GET projects list now that we've created a few.
    // TODO-coverage: pagination
    // TODO-coverage: marker even without pagination
    let initial_projects =
        projects_list(&client, &projects_url, "", None).await;
    assert_eq!(initial_projects.len(), 3);
    assert_eq!(initial_projects[0].identity.id, new_project_ids[0]);
    assert_eq!(initial_projects[0].identity.name, "simproject1");
    assert!(!initial_projects[0].identity.description.is_empty());
    assert_eq!(initial_projects[1].identity.id, new_project_ids[1]);
    assert_eq!(initial_projects[1].identity.name, "simproject2");
    assert!(!initial_projects[1].identity.description.is_empty());
    assert_eq!(initial_projects[2].identity.id, new_project_ids[2]);
    assert_eq!(initial_projects[2].identity.name, "simproject3");
    assert!(!initial_projects[2].identity.description.is_empty());

    // Basic test of out-of-the-box GET project
    let project = project_get(&client, "/v1/projects/simproject2").await;
    let expected = &initial_projects[1];
    assert_eq!(project.identity.id, expected.identity.id);
    assert_eq!(project.identity.name, expected.identity.name);
    assert_eq!(project.identity.description, expected.identity.description);
    assert!(!project.identity.description.is_empty());

    // Delete "simproject2", but first delete:
    // - The default subnet within the default VPC
    // - The default VPC
    NexusRequest::object_delete(
        client,
        "/v1/vpc-subnets/default?project=simproject2&vpc=default",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap();
    NexusRequest::object_delete(client, "/v1/vpcs/default?project=simproject2")
        .authn_as(AuthnMode::PrivilegedUser)
        .execute()
        .await
        .unwrap();
    NexusRequest::object_delete(client, "/v1/projects/simproject2")
        .authn_as(AuthnMode::PrivilegedUser)
        .execute()
        .await
        .unwrap();

    // Having deleted "simproject2", verify "GET", "PUT", and "DELETE" on
    // it all 404
    for method in [Method::GET, Method::DELETE] {
        NexusRequest::expect_failure(
            client,
            StatusCode::NOT_FOUND,
            method,
            "/v1/projects/simproject2",
        )
        .authn_as(AuthnMode::PrivilegedUser)
        .execute()
        .await
        .expect("failed to make request");
    }
    NexusRequest::new(
        RequestBuilder::new(client, Method::PUT, "/v1/projects/simproject2")
            .body(Some(&project::ProjectUpdate {
                identity: IdentityMetadataUpdateParams {
                    name: None,
                    description: None,
                },
            }))
            .expect_status(Some(StatusCode::NOT_FOUND)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("failed to make request");

    // Similarly, verify GET projects list
    let expected_projects: Vec<&Project> = initial_projects
        .iter()
        .filter(|p| p.identity.name != "simproject2")
        .collect();
    let new_projects = projects_list(&client, "/v1/projects", "", None).await;
    assert_eq!(new_projects.len(), expected_projects.len());
    assert_eq!(new_projects[0].identity.id, expected_projects[0].identity.id);
    assert_eq!(
        new_projects[0].identity.name,
        expected_projects[0].identity.name
    );
    assert_eq!(
        new_projects[0].identity.description,
        expected_projects[0].identity.description
    );
    assert_eq!(new_projects[1].identity.id, expected_projects[1].identity.id);
    assert_eq!(
        new_projects[1].identity.name,
        expected_projects[1].identity.name
    );
    assert_eq!(
        new_projects[1].identity.description,
        expected_projects[1].identity.description
    );

    // Update "simproject3".  We'll make sure that's reflected in the other
    // requests.
    let project_update = project::ProjectUpdate {
        identity: IdentityMetadataUpdateParams {
            name: None,
            description: Some("Li'l lightnin'".to_string()),
        },
    };
    let project = NexusRequest::object_put(
        client,
        "/v1/projects/simproject3",
        Some(&project_update),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("expected success")
    .parsed_body::<Project>()
    .expect("failed to parse Project from PUT response");
    assert_eq!(project.identity.id, new_project_ids[2]);
    assert_eq!(project.identity.name, "simproject3");
    assert_eq!(project.identity.description, "Li'l lightnin'");

    let expected = project;
    let project = project_get(&client, "/v1/projects/simproject3").await;
    assert_eq!(project.identity.name, expected.identity.name);
    assert_eq!(project.identity.description, expected.identity.description);
    assert_eq!(project.identity.description, "Li'l lightnin'");

    // Update "simproject3" in a way that changes its name.  This is a deeper
    // operation under the hood.  This case also exercises changes to multiple
    // fields in one request.
    let project_update = project::ProjectUpdate {
        identity: IdentityMetadataUpdateParams {
            name: Some("lil-lightnin".parse().unwrap()),
            description: Some("little lightning".to_string()),
        },
    };
    let project = NexusRequest::object_put(
        client,
        "/v1/projects/simproject3",
        Some(&project_update),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("expected success")
    .parsed_body::<Project>()
    .expect("failed to parse Project from PUT response");
    assert_eq!(project.identity.id, new_project_ids[2]);
    assert_eq!(project.identity.name, "lil-lightnin");
    assert_eq!(project.identity.description, "little lightning");

    NexusRequest::expect_failure(
        client,
        StatusCode::NOT_FOUND,
        Method::GET,
        "/v1/projects/simproject3",
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("expected success");

    // Try to create a project with a name that conflicts with an existing one.
    let project_create = project::ProjectCreate {
        identity: IdentityMetadataCreateParams {
            name: "simproject1".parse().unwrap(),
            description: "a duplicate of simproject1".to_string(),
        },
        defaults: None,
    };
    let error = NexusRequest::new(
        RequestBuilder::new(client, Method::POST, &projects_url)
            .body(Some(&project_create))
            .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("expected request to fail")
    .parsed_body::<HttpErrorResponseBody>()
    .unwrap();
    assert_eq!("already exists: project \"simproject1\"", error.message);

    // TODO-coverage try to rename it to a name that conflicts

    // Try to create a project with an unsupported name.
    // TODO-polish why doesn't serde include the field name in this error?
    #[derive(Serialize)]
    struct BadProject {
        name: &'static str,
        description: &'static str,
    }
    let error = NexusRequest::new(
        RequestBuilder::new(client, Method::POST, &projects_url)
            .body(Some(&BadProject {
                name: "sim_project",
                description: "underscore",
            }))
            .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("expected request to fail")
    .parsed_body::<HttpErrorResponseBody>()
    .unwrap();
    assert!(error.message.starts_with(
        "unable to parse JSON body: name contains invalid character: \"_\" \
         (allowed characters are lowercase ASCII, digits, and \"-\""
    ));

    // Now, really do create another project.
    let project_create = project::ProjectCreate {
        identity: IdentityMetadataCreateParams {
            name: "honor-roller".parse().unwrap(),
            description: "a soapbox racer".to_string(),
        },
        defaults: None,
    };
    let project: Project =
        NexusRequest::objects_post(client, projects_url, &project_create)
            .authn_as(AuthnMode::PrivilegedUser)
            .execute()
            .await
            .expect("failed to make request")
            .parsed_body()
            .unwrap();
    assert_eq!(project.identity.name, "honor-roller");
    assert_eq!(project.identity.description, "a soapbox racer");

    // List projects again and verify all of our changes.  We should have:
    //
    // - "honor-roller" with description "a soapbox racer"
    // - "lil-lightnin" with description "little lightning"
    // - "simproject1", same as when it was created.
    let projects = projects_list(&client, &projects_url, "", None).await;
    assert_eq!(projects.len(), 3);
    assert_eq!(projects[0].identity.name, "honor-roller");
    assert_eq!(projects[0].identity.description, "a soapbox racer");
    assert_eq!(projects[1].identity.name, "lil-lightnin");
    assert_eq!(projects[1].identity.description, "little lightning");
    assert_eq!(projects[2].identity.name, "simproject1");
    assert!(!projects[2].identity.description.is_empty());
}

#[nexus_test]
async fn test_projects_list(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    // Verify that there are no projects to begin with.
    let projects_url = "/v1/projects";
    assert_eq!(projects_list(&client, &projects_url, "", None).await.len(), 0);

    // Create a large number of projects that we can page through.
    let projects_total = 10;
    let projects_subset = 3;
    let mut projects_created = Vec::with_capacity(projects_total);
    for _ in 0..projects_total {
        // We'll use uuids for the names to make sure that works, and that we
        // can paginate through by _name_ even though the names happen to be
        // uuids.  Names have to start with a letter and can't exactly match
        // a uuid though, so we'll use a prefix.
        let mut name = Uuid::new_v4().to_string();
        name.insert_str(0, "project-");
        let project = create_project(&client, &name).await;
        projects_created.push(project.identity);
    }

    let project_names_by_name = {
        let mut clone = projects_created.clone();
        clone.sort_by_key(|v| v.name.clone());
        assert_ne!(clone, projects_created);
        clone.iter().map(|v| v.name.clone()).collect::<Vec<Name>>()
    };

    let project_names_by_id = {
        let mut clone = projects_created.clone();
        clone.sort_by_key(|v| v.id);
        assert_ne!(clone, projects_created);
        clone.iter().map(|v| v.id).collect::<Vec<Uuid>>()
    };

    // Page through all the projects in the default order, which should be in
    // increasing order of name.
    let found_projects_by_name =
        projects_list(&client, projects_url, "", Some(projects_subset)).await;
    assert_eq!(found_projects_by_name.len(), project_names_by_name.len());
    assert_eq!(
        project_names_by_name,
        found_projects_by_name
            .iter()
            .map(|v| v.identity.name.clone())
            .collect::<Vec<Name>>()
    );

    // Page through all the projects in ascending order by name, which should be
    // the same as above.
    let found_projects_by_name = projects_list(
        &client,
        projects_url,
        "sort_by=name_ascending",
        Some(projects_subset),
    )
    .await;
    assert_eq!(found_projects_by_name.len(), project_names_by_name.len());
    assert_eq!(
        project_names_by_name,
        found_projects_by_name
            .iter()
            .map(|v| v.identity.name.clone())
            .collect::<Vec<Name>>()
    );

    // Page through all the projects in descending order by name, which should be
    // the reverse of the above.
    let mut found_projects_by_name = projects_list(
        &client,
        projects_url,
        "sort_by=name_descending",
        Some(projects_subset),
    )
    .await;
    assert_eq!(found_projects_by_name.len(), project_names_by_name.len());
    found_projects_by_name.reverse();
    assert_eq!(
        project_names_by_name,
        found_projects_by_name
            .iter()
            .map(|v| v.identity.name.clone())
            .collect::<Vec<Name>>()
    );

    // Page through the projects in ascending order by id.
    let found_projects_by_id = projects_list(
        &client,
        projects_url,
        "sort_by=id_ascending",
        Some(projects_subset),
    )
    .await;
    assert_eq!(found_projects_by_id.len(), project_names_by_id.len());
    assert_eq!(
        project_names_by_id,
        found_projects_by_id
            .iter()
            .map(|v| v.identity.id)
            .collect::<Vec<Uuid>>()
    );
}

#[nexus_test]
async fn test_ping(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    let health = NexusRequest::object_get(client, "/v1/ping")
        .execute_and_parse_unwrap::<system::Ping>()
        .await;
    assert_eq!(health.status, system::PingStatus::Ok);
}

#[tokio::test]
async fn test_ping_on_second_external_address() {
    let cptestctx =
        ControlPlaneBuilder::new("test_ping_on_second_external_address")
            .customize_nexus_config(&|config| {
                config.deployment.dropshot_external_additional_addresses =
                    vec!["[::1]:0".parse().unwrap()];
            })
            .start::<omicron_nexus::Server>()
            .await;
    let second_address = *cptestctx
        .server
        .get_all_http_server_external_addresses()
        .get(1)
        .expect("second external server should be running");
    let second_client =
        ClientTestContext::new(second_address, cptestctx.logctx.log.clone());
    let health = NexusRequest::object_get(&second_client, "/v1/ping")
        .execute_and_parse_unwrap::<system::Ping>()
        .await;
    assert_eq!(health.status, system::PingStatus::Ok);

    cptestctx.teardown().await;
}

#[nexus_test]
async fn test_version(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    // No `authn_as`: the endpoint has to work without authentication.
    let version = NexusRequest::object_get(client, "/v1/version")
        .execute_and_parse_unwrap::<system::SystemVersion>()
        .await;
    assert_eq!(version.api_version, nexus_external_api::latest_version());
    // The system version is the major version from tools/pins.toml.
    let pins = include_str!("../../../tools/pins.toml");
    let expected = format!("\nsystem_version = \"{}.", version.system_version);
    assert!(pins.contains(&expected), "{expected:?} not in pins.toml");
}

/// Test that the external API returns gzip-compressed responses when the
/// client sends Accept-Encoding: gzip.
#[nexus_test]
async fn test_gzip_compression(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    // Create several projects so the response body exceeds the minimum
    // compression threshold (512 bytes).
    for i in 0..10 {
        create_project(&client, &format!("project-{i}")).await;
    }

    // With Accept-Encoding: gzip, response should be compressed.
    let response = NexusRequest::new(
        RequestBuilder::new(client, Method::GET, "/v1/projects")
            .header(http::header::ACCEPT_ENCODING, "gzip")
            .expect_status(Some(StatusCode::OK)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap();

    assert_eq!(
        response.headers.get(http::header::CONTENT_ENCODING).unwrap(),
        "gzip",
    );

    // Decompress and verify the body is valid JSON.
    let compressed_len = response.body.len();
    let mut decoder = flate2::read::GzDecoder::new(&response.body[..]);
    let mut decompressed = String::new();
    std::io::Read::read_to_string(&mut decoder, &mut decompressed).unwrap();
    let page: dropshot::ResultsPage<Project> =
        serde_json::from_str(&decompressed).unwrap();
    assert_eq!(page.items.len(), 10);

    // Without Accept-Encoding: gzip, response should not be compressed.
    let response = NexusRequest::object_get(client, "/v1/projects")
        .authn_as(AuthnMode::PrivilegedUser)
        .execute()
        .await
        .unwrap();
    assert!(response.headers.get(http::header::CONTENT_ENCODING).is_none());

    let uncompressed_len = response.body.len();
    assert!(
        compressed_len < uncompressed_len,
        "compressed body ({compressed_len} bytes) should be smaller \
         than uncompressed body ({uncompressed_len} bytes)"
    );

    // Accept-Encoding: gzip;q=0 explicitly refuses gzip, so the response
    // should not be compressed even though the client mentions gzip. This
    // verifies that q-value parsing is wired up correctly through the
    // dropshot config.
    let response = NexusRequest::new(
        RequestBuilder::new(client, Method::GET, "/v1/projects")
            .header(http::header::ACCEPT_ENCODING, "gzip;q=0")
            .expect_status(Some(StatusCode::OK)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap();
    assert!(response.headers.get(http::header::CONTENT_ENCODING).is_none());

    // Even when a response is too small to compress, dropshot should still
    // set Vary: Accept-Encoding on a compressible content type so caches
    // behave correctly. /v1/ping returns a tiny JSON body well under the
    // 512-byte compression threshold.
    let response = NexusRequest::new(
        RequestBuilder::new(client, Method::GET, "/v1/ping")
            .header(http::header::ACCEPT_ENCODING, "gzip")
            .expect_status(Some(StatusCode::OK)),
    )
    .execute()
    .await
    .unwrap();
    assert!(response.headers.get(http::header::CONTENT_ENCODING).is_none());
    let vary_values: Vec<_> = response
        .headers
        .get_all(http::header::VARY)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    assert!(
        vary_values.iter().any(|v| v
            .split(',')
            .any(|entry| entry.trim().eq_ignore_ascii_case("accept-encoding"))),
        "expected Vary: Accept-Encoding on small uncompressed response, got {vary_values:?}",
    );
}

/// Test that the external API rejects requests for versions outside the range
/// that it supports.
#[nexus_test]
async fn test_api_version_range(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;
    let oldest = nexus_external_api::oldest_version();
    let latest = nexus_external_api::latest_version();

    // Requests for the oldest and latest supported versions succeed.
    for version in [&oldest, &latest] {
        ping_with_api_version(client, version, StatusCode::OK).await;
    }

    // Requests for versions older than the oldest supported version or newer
    // than the latest supported version fail.  Each error should say what is
    // wrong with the requested version and report it and the latest one.
    let too_old = semver::Version::new(oldest.major - 1, 0, 0);
    let too_new = semver::Version::new(latest.major + 1, 0, 0);
    for (version, problem) in
        [(&too_old, "no longer supported"), (&too_new, "too new")]
    {
        let response =
            ping_with_api_version(client, version, StatusCode::BAD_REQUEST)
                .await;
        let error: HttpErrorResponseBody = response.parsed_body().unwrap();
        assert_eq!(error.error_code.as_deref(), Some("ApiVersionMismatch"));
        for expected in [problem, &version.to_string(), &latest.to_string()] {
            assert!(
                error.message.contains(expected),
                "expected error message to contain {expected:?}, found: {:?}",
                error.message,
            );
        }
    }
}

/// Makes a ping request with the given API version, expecting the given status
async fn ping_with_api_version(
    client: &ClientTestContext,
    version: &semver::Version,
    expected_status: StatusCode,
) -> nexus_test_utils::http_testing::TestResponse {
    NexusRequest::new(
        RequestBuilder::new(client, Method::GET, "/v1/ping")
            .header(omicron_common::api::VERSION_HEADER, version.to_string())
            .expect_status(Some(expected_status)),
    )
    .execute()
    .await
    .unwrap_or_else(|error| {
        panic!(
            "ping with API version {version} (expecting {expected_status}): \
             {error:#}"
        )
    })
}
