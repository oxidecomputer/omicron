// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Integration tests for operating on certificates

use display_error_chain::ErrorChainExt;
use dropshot::HttpErrorResponseBody;
use dropshot::ResultsPage;
use dropshot::test_util::ClientTestContext;
use futures::TryStreamExt;
use http::StatusCode;
use http::method::Method;
use internal_dns_types::names::DNS_ZONE_EXTERNAL_TESTING;
use nexus_db_lookup::LookupPath;
use nexus_db_queries::context::OpContext;
use nexus_test_utils::http_testing::AuthnMode;
use nexus_test_utils::http_testing::NexusRequest;
use nexus_test_utils::resource_helpers::create_certificate;
use nexus_test_utils::resource_helpers::create_local_user;
use nexus_test_utils::resource_helpers::create_silo;
use nexus_test_utils::resource_helpers::delete_certificate;
use nexus_test_utils::resource_helpers::grant_iam;
use nexus_test_utils::resource_helpers::object_create;
use nexus_test_utils::resource_helpers::object_create_error;
use nexus_test_utils::resource_helpers::object_delete;
use nexus_test_utils::resource_helpers::object_delete_error;
use nexus_test_utils::resource_helpers::object_get;
use nexus_test_utils::resource_helpers::object_get_error;
use nexus_test_utils::resource_helpers::objects_list_page_authz;
use nexus_test_utils::resource_helpers::test_params;
use nexus_test_utils_macros::nexus_test;
use nexus_types::external_api::certificate::{
    Certificate, CertificateCreate, ServiceUsingCertificate,
};
use nexus_types::external_api::policy::{FleetRole, SiloRole};
use nexus_types::external_api::silo::SiloIdentityMode;
use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::internal::nexus::Certificate as InternalCertificate;
use omicron_test_utils::certificates::CertificateChain;
use omicron_test_utils::dev::poll::CondCheckError;
use omicron_test_utils::dev::poll::wait_for_condition;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::SiloUserUuid;
use omicron_uuid_kinds::SiloUuid;
use oxide_client::ClientCurrentUserExt;
use oxide_client::ClientSilosExt;
use oxide_client::ClientSystemSilosExt;
use oxide_client::CustomDnsResolver;
use std::sync::Arc;
use std::time::Duration;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

const CERTS_URL: &str = "/v1/certificates";
const CERT_NAME: &str = "my-certificate";
const CERT_NAME2: &str = "my-other-certificate";
const LAST_CERT_ERROR: &str = "cannot delete the last certificate for a silo; \
    create another certificate first";

async fn certs_list(client: &ClientTestContext) -> Vec<Certificate> {
    NexusRequest::iter_collection_authn(client, CERTS_URL, "", None)
        .await
        .expect("failed to list certificates")
        .all_items
}

async fn cert_get(client: &ClientTestContext, cert_name: &str) -> Certificate {
    let cert_url = format!("{CERTS_URL}/{}", cert_name);
    NexusRequest::object_get(client, &cert_url)
        .authn_as(AuthnMode::PrivilegedUser)
        .execute()
        .await
        .expect("failed to issue GET requst for certificate")
        .parsed_body()
        .expect("failed to parse response for certificate GET request")
}

async fn cert_get_expect_not_found(client: &ClientTestContext) {
    let cert_url = format!("{CERTS_URL}/{}", CERT_NAME);
    let error = NexusRequest::expect_failure(
        client,
        StatusCode::NOT_FOUND,
        Method::GET,
        &cert_url,
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("unexpected success")
    .parsed_body::<dropshot::HttpErrorResponseBody>()
    .unwrap();
    assert_eq!(
        error.message,
        format!("not found: certificate with name \"{}\"", CERT_NAME)
    );
}

async fn cert_create_expect_error(
    client: &ClientTestContext,
    name: &str,
    cert: String,
    key: String,
) -> String {
    let url = CERTS_URL.to_string();
    let params = CertificateCreate {
        identity: IdentityMetadataCreateParams {
            name: name.parse().unwrap(),
            description: String::from("sells rainsticks"),
        },
        cert,
        key,
        service: ServiceUsingCertificate::ExternalApi,
    };

    NexusRequest::expect_failure_with_body(
        client,
        StatusCode::BAD_REQUEST,
        Method::POST,
        &url,
        &params,
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("unexpected success")
    .parsed_body::<dropshot::HttpErrorResponseBody>()
    .expect("failed to parse error response")
    .message
}

async fn cert_delete_expect_not_found(client: &ClientTestContext) {
    let cert_url = format!("{CERTS_URL}/{}", CERT_NAME);
    let error: HttpErrorResponseBody = NexusRequest::expect_failure(
        client,
        StatusCode::NOT_FOUND,
        Method::DELETE,
        &cert_url,
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .unwrap()
    .parsed_body()
    .unwrap();
    assert_eq!(
        error.message,
        format!("not found: certificate with name \"{}\"", CERT_NAME),
    );
}

#[nexus_test]
async fn test_not_found_before_creation(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    let certs = certs_list(&client).await;
    assert!(certs.is_empty());

    // Make sure we get a 404 if we fetch one.
    cert_get_expect_not_found(&client).await;

    // We should also get a 404 if we delete one.
    cert_delete_expect_not_found(&client).await;
}

#[nexus_test]
async fn test_crud(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    let certs = certs_list(&client).await;
    assert!(certs.is_empty());

    let chain = CertificateChain::new(cptestctx.wildcard_silo_dns_name());
    let (cert, key) =
        (chain.cert_chain_as_pem(), chain.end_cert_private_key_as_pem());

    // We can create a new certificate
    create_certificate(&client, CERT_NAME, cert.clone(), key.clone()).await;

    // The certificate can be listed or accessed directly
    let list = certs_list(&client).await;
    assert_eq!(list.len(), 1, "Expected exactly one certificate");
    assert_eq!(list[0].identity.name, CERT_NAME);
    let fetched_cert = cert_get(&client, CERT_NAME).await;
    assert_eq!(fetched_cert.identity.name, CERT_NAME);

    // Cannot create a certificate with the same name twice.
    let message =
        cert_create_expect_error(&client, CERT_NAME, cert.clone(), key.clone())
            .await;
    assert_eq!(message, format!("already exists: certificate \"{CERT_NAME}\""));

    // However, we can create a certificate with a different name.
    create_certificate(&client, CERT_NAME2, cert.clone(), key.clone()).await;
    let list = certs_list(&client).await;
    assert_eq!(list.len(), 2, "Expected exactly two certificates");

    // We can delete a certificate, and it no longer appears in the API
    delete_certificate(&client, CERT_NAME).await;
    let list = certs_list(&client).await;
    assert_eq!(list.len(), 1, "Expected exactly one certificate");
    assert_eq!(list[0].identity.name, CERT_NAME2);
    cert_get_expect_not_found(&client).await;
    cert_delete_expect_not_found(&client).await;

    // But we can't delete the silo's last certificate
    let error = object_delete_error(
        client,
        &format!("{CERTS_URL}/{CERT_NAME2}"),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(error.message, LAST_CERT_ERROR);
    let list = certs_list(&client).await;
    assert_eq!(list.len(), 1, "Expected exactly one certificate");
    assert_eq!(list[0].identity.name, CERT_NAME2);
}

#[nexus_test]
async fn test_cannot_create_certificate_with_bad_key(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;

    let chain = CertificateChain::new(cptestctx.wildcard_silo_dns_name());
    let (cert, der_key) =
        (chain.cert_chain_as_pem(), chain.end_cert_private_key_as_der());

    let key = String::from_utf8_lossy(&der_key).to_string();

    // Cannot create a certificate with a bad key (e.g. not PEM encoded)
    let error = cert_create_expect_error(&client, CERT_NAME, cert, key).await;
    let expected = "Failed to parse private key";
    assert!(
        error.contains(expected),
        "{error:?} does not contain {expected:?}"
    );
}

#[nexus_test]
async fn test_cannot_create_certificate_with_mismatched_key(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;

    let chain1 = CertificateChain::new(cptestctx.wildcard_silo_dns_name());
    let cert1 = chain1.cert_chain_as_pem();

    let chain2 = CertificateChain::new(cptestctx.wildcard_silo_dns_name());
    let key2 = chain2.end_cert_private_key_as_pem();

    // Cannot create a certificate with a key that doesn't match the cert
    let error = cert_create_expect_error(&client, CERT_NAME, cert1, key2).await;
    let expected = "Certificate and private key do not match";
    assert!(
        error.contains(expected),
        "{error:?} does not contain {expected:?}"
    );
}

#[nexus_test]
async fn test_cannot_create_certificate_with_bad_cert(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;

    let chain = CertificateChain::new(cptestctx.wildcard_silo_dns_name());
    let (cert, key) =
        (chain.cert_chain_as_pem(), chain.end_cert_private_key_as_pem());

    let tmp =
        cert.as_bytes().into_iter().map(|c| c ^ 0x7f).collect::<Vec<u8>>();

    let cert = String::from_utf8(tmp).unwrap();

    let error = cert_create_expect_error(&client, CERT_NAME, cert, key).await;

    // TODO-correctness It's suprising this is the error we get back instead of
    // "Failed to parse certificate". Why?
    let expected = "Certificate exists, but is empty";
    assert!(
        error.contains(expected),
        "{error:?} does not contain {expected:?}"
    );
}

#[nexus_test]
async fn test_cannot_create_certificate_with_expired_cert(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;

    let mut params =
        rcgen::CertificateParams::new(vec![cptestctx.wildcard_silo_dns_name()]);
    params.not_after = std::time::SystemTime::UNIX_EPOCH.into();

    let chain = CertificateChain::with_params(params);
    let (cert, key) =
        (chain.cert_chain_as_pem(), chain.end_cert_private_key_as_pem());

    let error = cert_create_expect_error(&client, CERT_NAME, cert, key).await;
    let expected = "Certificate exists, but is expired";
    assert!(
        error.contains(expected),
        "{error:?} does not contain {expected:?}"
    );
}

#[nexus_test]
async fn test_cannot_create_certificate_with_incorrect_subject_alt_name(
    cptestctx: &ControlPlaneTestContext,
) {
    let client = &cptestctx.external_client;

    let bad_subject_alt_name =
        format!("some-other-silo.sys.{}", cptestctx.external_dns_zone_name);

    let chain = CertificateChain::new(&bad_subject_alt_name);
    let (cert, key) =
        (chain.cert_chain_as_pem(), chain.end_cert_private_key_as_pem());

    let error = cert_create_expect_error(&client, CERT_NAME, cert, key).await;
    for expected in [
        "Certificate not valid for".to_string(),
        format!("SANs: {bad_subject_alt_name}"),
    ] {
        assert!(
            error.contains(&expected),
            "{error:?} does not contain {expected:?}"
        );
    }
}

#[nexus_test]
async fn test_system_certificates_crud(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    // The privileged user lives in the default test silo. Create another silo
    // to manage certificates in.
    let other_silo =
        create_silo(client, "other-silo", SiloIdentityMode::LocalOnly).await;
    let other_silo_name = other_silo.identity.name.as_str();
    let other_silo_id = other_silo.identity.id;
    let system_certs_url =
        format!("/v1/system/certificates?silo={other_silo_name}");
    let system_certs_list = async |silo: &str| -> Vec<Certificate> {
        objects_list_page_authz(
            client,
            &format!("/v1/system/certificates?silo={silo}"),
        )
        .await
        .items
    };

    assert!(system_certs_list(other_silo_name).await.is_empty());

    // A certificate that's not valid for the target silo is rejected.
    let bad_chain = CertificateChain::new(format!(
        "{}.sys.{}",
        cptestctx.silo_name, cptestctx.external_dns_zone_name
    ));
    let bad_params = CertificateCreate {
        identity: IdentityMetadataCreateParams {
            name: CERT_NAME.parse().unwrap(),
            description: String::new(),
        },
        cert: bad_chain.cert_chain_as_pem(),
        key: bad_chain.end_cert_private_key_as_pem(),
        service: ServiceUsingCertificate::ExternalApi,
    };
    let error = object_create_error(
        client,
        &system_certs_url,
        &bad_params,
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        error.message.contains("Certificate not valid for"),
        "unexpected error: {}",
        error.message
    );

    // Create a certificate valid only for the other silo.
    let chain = CertificateChain::new(format!(
        "{other_silo_name}.sys.{}",
        cptestctx.external_dns_zone_name
    ));
    let params = CertificateCreate {
        cert: chain.cert_chain_as_pem(),
        key: chain.end_cert_private_key_as_pem(),
        ..bad_params
    };
    let created: Certificate =
        object_create(client, &system_certs_url, &params).await;
    assert_eq!(created.identity.name, CERT_NAME);

    // It shows up in the other silo, not the caller's silo.
    let list = system_certs_list(other_silo_name).await;
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].identity.id, created.identity.id);
    assert!(certs_list(client).await.is_empty());
    assert!(system_certs_list(cptestctx.silo_name.as_str()).await.is_empty());
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let opctx = OpContext::for_tests(
        cptestctx.logctx.log.new(slog::o!()),
        datastore.clone(),
    );
    let (.., db_cert) = LookupPath::new(&opctx, datastore)
        .certificate_id(created.identity.id)
        .fetch()
        .await
        .unwrap();
    assert_eq!(db_cert.silo_id(), SiloUuid::from_untyped_uuid(other_silo_id));

    // Names are unique per silo.
    let error = object_create_error(
        client,
        &system_certs_url,
        &params,
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(
        error.message,
        format!("already exists: certificate \"{CERT_NAME}\"")
    );

    // Fetch by name (with silo) and by ID (without silo).
    let by_name_url =
        format!("/v1/system/certificates/{CERT_NAME}?silo={other_silo_name}");
    let by_id_url = format!("/v1/system/certificates/{}", created.identity.id);
    for url in [&by_name_url, &by_id_url] {
        let fetched: Certificate = object_get(client, url).await;
        assert_eq!(fetched.identity.id, created.identity.id);
    }

    // The current-silo endpoints can't reach the other silo's certificate by
    // ID, even for a fleet admin who can manage it through the system
    // endpoints.
    let current_silo_by_id_url =
        format!("/v1/certificates/{}", created.identity.id);
    object_get_error(client, &current_silo_by_id_url, StatusCode::NOT_FOUND)
        .await;
    object_delete_error(client, &current_silo_by_id_url, StatusCode::NOT_FOUND)
        .await;

    // The silo must be given with a name and must not be given with an ID.
    for (url, expected) in [
        (
            format!("/v1/system/certificates/{CERT_NAME}"),
            "certificate should either be a UUID or silo should be specified",
        ),
        (
            format!(
                "/v1/system/certificates/{}?silo={other_silo_name}",
                created.identity.id
            ),
            "when providing certificate as an ID, silo should not be \
             specified",
        ),
    ] {
        for error in [
            object_get_error(client, &url, StatusCode::BAD_REQUEST).await,
            object_delete_error(client, &url, StatusCode::BAD_REQUEST).await,
        ] {
            assert_eq!(error.message, expected);
        }
    }

    // A name in the wrong silo is not found.
    object_get_error(
        client,
        &format!(
            "/v1/system/certificates/{CERT_NAME}?silo={}",
            cptestctx.silo_name
        ),
        StatusCode::NOT_FOUND,
    )
    .await;

    // Make sure the last cert check is silo-scoped, i.e., a certificate
    // existing in another silo doesn't let us delete the target silo's last
    // certificate.
    let caller_chain =
        CertificateChain::new(cptestctx.wildcard_silo_dns_name());
    create_certificate(
        client,
        CERT_NAME,
        caller_chain.cert_chain_as_pem(),
        caller_chain.end_cert_private_key_as_pem(),
    )
    .await;
    for url in [&by_name_url, &by_id_url] {
        let error =
            object_delete_error(client, url, StatusCode::BAD_REQUEST).await;
        assert_eq!(error.message, LAST_CERT_ERROR);
    }

    // With a second certificate in the silo, delete by name, recreate, and
    // delete by ID.
    let params2 = CertificateCreate {
        identity: IdentityMetadataCreateParams {
            name: CERT_NAME2.parse().unwrap(),
            description: String::new(),
        },
        ..params.clone()
    };
    let created2: Certificate =
        object_create(client, &system_certs_url, &params2).await;
    object_delete(client, &by_name_url).await;
    let list = system_certs_list(other_silo_name).await;
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].identity.id, created2.identity.id);
    let created: Certificate =
        object_create(client, &system_certs_url, &params).await;
    object_delete(
        client,
        &format!("/v1/system/certificates/{}", created.identity.id),
    )
    .await;
    let list = system_certs_list(other_silo_name).await;
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].identity.id, created2.identity.id);
}

/// Make a request as `authn` and check that it fails with `status`
async fn expect_status(
    client: &ClientTestContext,
    authn: &AuthnMode,
    method: Method,
    url: &str,
    status: u16,
) {
    let status = StatusCode::from_u16(status).unwrap();
    NexusRequest::expect_failure(client, status, method, url)
        .authn_as(authn.clone())
        .execute()
        .await
        .unwrap();
}

/// Make a POST as `authn` and check that it fails with `status`
async fn expect_post_status(
    client: &ClientTestContext,
    authn: &AuthnMode,
    url: &str,
    body: &CertificateCreate,
    status: u16,
) {
    let status = StatusCode::from_u16(status).unwrap();
    NexusRequest::expect_failure_with_body(
        client,
        status,
        Method::POST,
        url,
        body,
    )
    .authn_as(authn.clone())
    .execute()
    .await
    .unwrap();
}

#[nexus_test]
async fn test_system_certificates_authz(cptestctx: &ControlPlaneTestContext) {
    let client = &cptestctx.external_client;

    // Create a silo with a silo administrator.
    let silo =
        create_silo(client, "admin-silo", SiloIdentityMode::LocalOnly).await;
    let silo_name = silo.identity.name.as_str();
    let admin_id = create_local_user(
        client,
        &silo,
        &"admin".parse().unwrap(),
        test_params::UserPassword::LoginDisallowed,
    )
    .await
    .id;
    grant_iam(
        client,
        &format!("/v1/system/silos/{silo_name}"),
        SiloRole::Admin,
        admin_id,
        AuthnMode::PrivilegedUser,
    )
    .await;
    let admin = AuthnMode::SiloUser(admin_id);

    // Create a fleet viewer. Fleet viewers can list and view any silo's
    // certificates, but can't create or delete them.
    let viewer_id = create_local_user(
        client,
        &silo,
        &"fleet-viewer".parse().unwrap(),
        test_params::UserPassword::LoginDisallowed,
    )
    .await
    .id;
    grant_iam(
        client,
        "/v1/system",
        FleetRole::Viewer,
        viewer_id,
        AuthnMode::PrivilegedUser,
    )
    .await;
    let viewer = AuthnMode::SiloUser(viewer_id);

    let chain = CertificateChain::new(cptestctx.wildcard_silo_dns_name());
    let params = CertificateCreate {
        identity: IdentityMetadataCreateParams {
            name: CERT_NAME.parse().unwrap(),
            description: String::new(),
        },
        cert: chain.cert_chain_as_pem(),
        key: chain.end_cert_private_key_as_pem(),
        service: ServiceUsingCertificate::ExternalApi,
    };

    // Create a certificate in the default test silo as a fleet administrator.
    let other_silo_name = cptestctx.silo_name.as_str();
    let other_url = format!("/v1/system/certificates?silo={other_silo_name}");
    let other_cert: Certificate =
        object_create(client, &other_url, &params).await;

    // The silo administrator can manage certificates in their own silo.
    let url = format!("/v1/system/certificates?silo={silo_name}");
    let created: Certificate =
        NexusRequest::objects_post(client, &url, &params)
            .authn_as(admin.clone())
            .execute_and_parse_unwrap()
            .await;
    let list: ResultsPage<Certificate> = NexusRequest::object_get(client, &url)
        .authn_as(admin.clone())
        .execute_and_parse_unwrap()
        .await;
    assert_eq!(list.items.len(), 1);
    assert_eq!(list.items[0].identity.id, created.identity.id);
    let by_name_url =
        format!("/v1/system/certificates/{CERT_NAME}?silo={silo_name}");
    let by_id_url = format!("/v1/system/certificates/{}", created.identity.id);
    for url in [&by_name_url, &by_id_url] {
        let fetched: Certificate = NexusRequest::object_get(client, url)
            .authn_as(admin.clone())
            .execute_and_parse_unwrap()
            .await;
        assert_eq!(fetched.identity.id, created.identity.id);
    }

    // But not in another silo, whether by silo, by name, or by ID.
    expect_post_status(client, &admin, &other_url, &params, 404).await;
    let other_by_name_url =
        format!("/v1/system/certificates/{CERT_NAME}?silo={other_silo_name}");
    let other_by_id_url =
        format!("/v1/system/certificates/{}", other_cert.identity.id);
    for (method, url) in [
        (Method::GET, &other_url),
        (Method::GET, &other_by_name_url),
        (Method::DELETE, &other_by_name_url),
        (Method::GET, &other_by_id_url),
        (Method::DELETE, &other_by_id_url),
    ] {
        expect_status(client, &admin, method, url, 404).await;
    }

    // A fleet viewer can list and view certificates in any silo, by name or
    // by ID.
    let list: ResultsPage<Certificate> =
        NexusRequest::object_get(client, &other_url)
            .authn_as(viewer.clone())
            .execute_and_parse_unwrap()
            .await;
    assert_eq!(list.items.len(), 1);
    assert_eq!(list.items[0].identity.id, other_cert.identity.id);
    for url in [&other_by_name_url, &other_by_id_url] {
        let fetched: Certificate = NexusRequest::object_get(client, url)
            .authn_as(viewer.clone())
            .execute_and_parse_unwrap()
            .await;
        assert_eq!(fetched.identity.id, other_cert.identity.id);
    }

    // A fleet viewer can also view their own silo's certificate through the
    // current-silo endpoint, even though they aren't a silo admin.
    let fetched: Certificate = NexusRequest::object_get(
        client,
        &format!("/v1/certificates/{CERT_NAME}"),
    )
    .authn_as(viewer.clone())
    .execute_and_parse_unwrap()
    .await;
    assert_eq!(fetched.identity.id, created.identity.id);

    // A fleet viewer still can't reach another silo's certificate by ID
    // through the current-silo endpoint.
    expect_status(
        client,
        &viewer,
        Method::GET,
        &format!("/v1/certificates/{}", other_cert.identity.id),
        404,
    )
    .await;

    // A fleet viewer can't create certificates. This must fail on
    // authorization before the certificate is validated against the silo's
    // DNS names, so an invalid certificate also produces a 403.
    let bad_chain = CertificateChain::new("bogus.example.com");
    let bad_params = CertificateCreate {
        cert: bad_chain.cert_chain_as_pem(),
        key: bad_chain.end_cert_private_key_as_pem(),
        ..params.clone()
    };
    expect_post_status(client, &viewer, &other_url, &params, 403).await;
    expect_post_status(client, &viewer, &other_url, &bad_params, 403).await;

    // A fleet viewer can't delete certificates either (403 since they can read
    // the certificate).
    expect_status(client, &viewer, Method::DELETE, &other_by_name_url, 403)
        .await;
    expect_status(client, &viewer, Method::DELETE, &other_by_id_url, 403).await;

    // A silo collaborator can read their own silo, so these get past the silo
    // lookup, but they still can't list, create, view, or delete certificates.
    let collaborator_id = create_local_user(
        client,
        &silo,
        &"collaborator".parse().unwrap(),
        test_params::UserPassword::LoginDisallowed,
    )
    .await
    .id;
    grant_iam(
        client,
        &format!("/v1/system/silos/{silo_name}"),
        SiloRole::Collaborator,
        collaborator_id,
        AuthnMode::PrivilegedUser,
    )
    .await;
    let collaborator = AuthnMode::SiloUser(collaborator_id);
    expect_status(client, &collaborator, Method::GET, &url, 403).await;
    expect_post_status(client, &collaborator, &url, &params, 403).await;
    expect_status(client, &collaborator, Method::GET, &by_name_url, 404).await;
    expect_status(client, &collaborator, Method::DELETE, &by_name_url, 404)
        .await;
    expect_status(client, &collaborator, Method::GET, &by_id_url, 404).await;
    expect_status(client, &collaborator, Method::DELETE, &by_id_url, 404).await;

    // Certificates in the silo can't be accessed by other silos' users.
    let unprivileged = AuthnMode::UnprivilegedUser;
    expect_status(client, &unprivileged, Method::GET, &by_id_url, 404).await;
    expect_status(client, &unprivileged, Method::DELETE, &by_id_url, 404).await;

    // The silo administrator can delete a certificate once it's not the
    // silo's last.
    let params2 = CertificateCreate {
        identity: IdentityMetadataCreateParams {
            name: CERT_NAME2.parse().unwrap(),
            description: String::new(),
        },
        ..params
    };
    NexusRequest::objects_post(client, &url, &params2)
        .authn_as(admin.clone())
        .execute_and_parse_unwrap::<Certificate>()
        .await;
    NexusRequest::object_delete(client, &by_id_url)
        .authn_as(admin)
        .execute()
        .await
        .unwrap();
}

#[tokio::test]
async fn test_silo_certificates() {
    // The goal of this test is to verify that Nexus serves the correct TLS
    // certificate for each incoming connection.  The correct TLS certificate
    // for a connection depends on the certificates configured for the Silo
    // whose endpoint the client used to reach Nexus.  So in order to test this,
    // we need to do a few things:
    //
    // 1. Stand up Nexus in a mode that will run its HTTP server with TLS.
    //    Easy enough: this just involves a slight tweak to the configuration.
    //
    //    Except that this means Nexus _won't_ be listening over HTTP.  That
    //    means we need to connect to it using a TLS-capable client.  Our usual
    //    test client is not TLS-capable.  Fortunately, the oxide-client is.
    //
    //    We also need to generate a TLS certificate, have Nexus use that, and
    //    then have our client trust it.  Again, because Nexus is not listening
    //    on HTTP, we can't use the usual APIs to add the certificate after
    //    Nexus is up.  We need to provide the certificate when initializing the
    //    rack.
    //
    //    All of this is required just to be able to have our test be able to
    //    talk to Nexus using HTTP/TLS.
    //
    // 2. Having done all that, we'll create two more certificates for two more
    //    Silos, create users in those Silos so that we can make requests, and
    //    then make requests as those users to list certificates and verify that
    //    the correct certificate (and only that certificate) appears in each
    //    Silo.
    //
    // 3. We'll do all this using separate reqwest clients for each Silo
    //    endpoint.  Each client will trust only its own Silo's certificate.  We
    //    will verify that these clients _can't_ make requests to the other Silo
    //    because it doesn't trust the certificate.

    // Create the certificates and metadata for the three Silos that we're going
    // to test with.
    let silo1 = SiloCert::new("test-suite-silo".parse().unwrap());
    let silo2 = SiloCert::new("silo2".parse().unwrap());
    let silo3 = SiloCert::new("silo3".parse().unwrap());

    // Start Nexus with a TLS server instead of its usual HTTP server.
    let cptestctx =
        nexus_test_utils::ControlPlaneBuilder::new("test_silo_certificates")
            .customize_nexus_config(&|config| {
                config.deployment.dropshot_external.tls = true;
            })
            .with_tls_cert(Some(silo1.cert.clone()))
            .start::<omicron_nexus::Server>()
            .await;

    let nexus_port = cptestctx.external_client.bind_address.port();

    // Log into silo1 (the Silo created during rack initialization) as the user
    // that was created when that Silo was created.  We'll use this session to
    // create the other Silos and their users.
    let resolver = Arc::new(
        CustomDnsResolver::new(
            cptestctx
                .external_dns
                .dns_server
                .sole_local_address()
                .expect("exactly one DNS address"),
        )
        .unwrap(),
    );
    let session_token = oxide_client::login(
        silo1.reqwest_client().dns_resolver(resolver.clone()),
        &silo1.login_url(nexus_port),
        cptestctx.user_name.as_ref().parse().unwrap(),
        "oxide".parse().unwrap(),
    )
    .await
    .expect("failed to log into recovery silo");

    let silo1_client = silo1.oxide_client(
        silo1.reqwest_client(),
        resolver.clone(),
        AuthnMode::Session(session_token),
        nexus_port,
    );

    // Using that user, create a second Silo.
    let silo2_cert = oxide_client::types::CertificateCreate::builder()
        .name(silo2.cert_name.clone())
        .description("")
        .cert(silo2.cert.cert.clone())
        .key(silo2.cert.key.clone())
        .service(oxide_client::types::ServiceUsingCertificate::ExternalApi);
    silo1_client
        .silo_create()
        .body(
            oxide_client::types::SiloCreate::builder()
                .name(silo2.silo_name.clone())
                .description("")
                .quotas(oxide_client::types::SiloQuotasCreate {
                    cpus: 0,
                    memory: oxide_client::types::ByteCount(0),
                    storage: oxide_client::types::ByteCount(0),
                })
                .identity_mode(oxide_client::types::SiloIdentityMode::LocalOnly)
                .tls_certificates(vec![silo2_cert.try_into().unwrap()]),
        )
        .send()
        .await
        .expect("failed to create Silo");

    // Create a local user in that Silo.
    let silo2_user: SiloUserUuid = SiloUserUuid::from_untyped_uuid(
        silo1_client
            .local_idp_user_create()
            .silo(silo2.silo_name.clone())
            .body(
                oxide_client::types::UserCreate::builder()
                    .external_id("testuser-silo2")
                    .password(
                        oxide_client::types::UserPassword::LoginDisallowed,
                    ),
            )
            .send()
            .await
            .expect("failed to create user")
            .into_inner()
            .id,
    );

    // Grant that user admin privileges on that Silo.
    let mut silo2_policy = silo1_client
        .silo_policy_view()
        .silo(silo2.silo_name.clone())
        .send()
        .await
        .unwrap()
        .into_inner();
    silo2_policy.role_assignments.push(
        oxide_client::types::SiloRoleRoleAssignment::builder()
            .identity_id(silo2_user.into_untyped_uuid())
            .identity_type(oxide_client::types::IdentityType::SiloUser)
            .role_name(oxide_client::types::SiloRole::Admin)
            .try_into()
            .unwrap(),
    );
    silo1_client
        .silo_policy_update()
        .silo(silo2.silo_name.clone())
        .body(silo2_policy)
        .send()
        .await
        .expect("failed to update Silo policy");

    // Create another Silo with an admin user in it.
    let silo3_cert = oxide_client::types::CertificateCreate::builder()
        .name(silo3.cert_name.clone())
        .description("")
        .cert(silo3.cert.cert.clone())
        .key(silo3.cert.key.clone())
        .service(oxide_client::types::ServiceUsingCertificate::ExternalApi);
    silo1_client
        .silo_create()
        .body(
            oxide_client::types::SiloCreate::builder()
                .name(silo3.silo_name.clone())
                .description("")
                .quotas(oxide_client::types::SiloQuotasCreate {
                    cpus: 0,
                    memory: oxide_client::types::ByteCount(0),
                    storage: oxide_client::types::ByteCount(0),
                })
                .identity_mode(oxide_client::types::SiloIdentityMode::LocalOnly)
                .tls_certificates(vec![silo3_cert.try_into().unwrap()]),
        )
        .send()
        .await
        .expect("failed to create Silo");

    let silo3_user: SiloUserUuid = SiloUserUuid::from_untyped_uuid(
        silo1_client
            .local_idp_user_create()
            .silo(silo3.silo_name.clone())
            .body(
                oxide_client::types::UserCreate::builder()
                    .external_id("testuser-silo3")
                    .password(
                        oxide_client::types::UserPassword::LoginDisallowed,
                    ),
            )
            .send()
            .await
            .expect("failed to create user")
            .into_inner()
            .id,
    );

    // Grant that user admin privileges on that Silo.
    let mut silo3_policy = silo1_client
        .silo_policy_view()
        .silo(silo3.silo_name.clone())
        .send()
        .await
        .unwrap()
        .into_inner();
    silo3_policy.role_assignments.push(
        oxide_client::types::SiloRoleRoleAssignment::builder()
            .identity_id(silo3_user.into_untyped_uuid())
            .identity_type(oxide_client::types::IdentityType::SiloUser)
            .role_name(oxide_client::types::SiloRole::Admin)
            .try_into()
            .unwrap(),
    );
    silo1_client
        .silo_policy_update()
        .silo(silo3.silo_name.clone())
        .body(silo3_policy)
        .send()
        .await
        .expect("failed to update Silo policy");

    // Verify that the user in silo 1 (the one created by the test suite) cannot
    // see any of the three certificates that we created in the other Silos.
    let certs = silo1_client
        .certificate_list()
        .stream()
        .try_collect::<Vec<_>>()
        .await
        .expect("failed to list certificates");
    assert_eq!(certs.len(), 1);
    // This is the name created during rack initialization.
    assert_eq!(certs[0].name, "default-1".parse().unwrap());

    // Similarly, create clients for the users in the other two Silos.  Note
    // that loading of the right certificates is asynchronous.  Wait for them to
    // show up.  (We only have to wait for silo3's because they will be
    // propagated in sequential order.)
    let silo2_client = silo2.oxide_client(
        silo2.reqwest_client(),
        resolver.clone(),
        AuthnMode::SiloUser(silo2_user),
        nexus_port,
    );
    let silo3_client = silo3.oxide_client(
        silo3.reqwest_client(),
        resolver.clone(),
        AuthnMode::SiloUser(silo3_user),
        nexus_port,
    );
    wait_for_condition(
        || async {
            match silo3_client.current_user_view().send().await {
                Ok(result) => {
                    assert_eq!(
                        SiloUserUuid::from_untyped_uuid(result.into_inner().id),
                        silo3_user
                    );
                    Ok(())
                }
                Err(oxide_client::Error::CommunicationError(error))
                    if error.is_connect() =>
                {
                    Err(CondCheckError::NotYet { status: None })
                }
                Err(e) => Err(CondCheckError::Failed(e)),
            }
        },
        &Duration::from_millis(50),
        &Duration::from_secs(30),
    )
    .await
    .unwrap_or_else(|error| {
        panic!(
            "failed to connect to silo3's endpoint within timeout: {:#}",
            error
        )
    });

    // Now make sure each client can see only the certificate for its own Silo.
    // This also exercises that Nexus is _serving_ the right certificate.
    // That's because each client is configured to trust only its own client's
    // certificate.
    let certs = silo2_client
        .certificate_list()
        .stream()
        .try_collect::<Vec<_>>()
        .await
        .expect("failed to list certificates");
    assert_eq!(certs.len(), 1);
    assert_eq!(certs[0].name, silo2.cert_name);

    let certs = silo3_client
        .certificate_list()
        .stream()
        .try_collect::<Vec<_>>()
        .await
        .expect("failed to list certificates");
    assert_eq!(certs.len(), 1);
    assert_eq!(certs[0].name, silo3.cert_name);

    // For good measure, to make sure we got the certificate stuff right, let's
    // try to use the wrong certificate to reach each endpoint and confirm that
    // we get a TLS error.
    let silo2_client_wrong_cert = silo2.oxide_client(
        silo3.reqwest_client(),
        resolver.clone(),
        AuthnMode::SiloUser(silo2_user),
        nexus_port,
    );
    let error =
        silo2_client_wrong_cert.current_user_view().send().await.expect_err(
            "unexpectedly connected with wrong certificate trusted",
        );
    if let oxide_client::Error::CommunicationError(error) = error {
        assert!(error.is_connect());
        assert!(
            error.chain().to_string().contains("invalid peer certificate"),
            "expected TLS certificate error, got: {}",
            error.chain()
        );
    } else {
        panic!(
            "unexpected error connecting with wrong certificate: {:#}",
            error
        );
    }
    let silo3_client_wrong_cert = silo3.oxide_client(
        silo2.reqwest_client(),
        resolver.clone(),
        AuthnMode::SiloUser(silo2_user),
        nexus_port,
    );
    let error =
        silo3_client_wrong_cert.current_user_view().send().await.expect_err(
            "unexpectedly connected with wrong certificate trusted",
        );
    if let oxide_client::Error::CommunicationError(error) = error {
        assert!(error.is_connect());
        assert!(
            error.chain().to_string().contains("invalid peer certificate"),
            "expected TLS certificate error, got: {}",
            error.chain()
        );
    } else {
        panic!(
            "unexpected error connecting with wrong certificate: {:#}",
            error
        );
    }

    cptestctx.teardown().await;
}

/// Helper for the certificate test
///
/// This structure keeps track of various metadata about a Silo to ensure
/// that we operate on it consistently.
struct SiloCert {
    silo_name: oxide_client::types::Name,
    dns_name: String,
    cert_name: oxide_client::types::Name,
    cert: InternalCertificate,
}

impl SiloCert {
    /// Given just the silo name, construct the DNS name, a new certificate
    /// chain for that DNS name, and a name for that certificate.
    fn new(silo_name: oxide_client::types::Name) -> SiloCert {
        let dns_name =
            format!("{}.sys.{}", silo_name.as_str(), DNS_ZONE_EXTERNAL_TESTING);
        let chain =
            CertificateChain::with_params(rcgen::CertificateParams::new(vec![
                dns_name.clone(),
            ]));
        let cert_name = format!("cert-{}", silo_name.as_str()).parse().unwrap();
        let cert = InternalCertificate {
            cert: chain.cert_chain_as_pem(),
            key: chain.end_cert_private_key_as_pem(),
        };
        SiloCert { silo_name, dns_name, cert_name, cert }
    }

    /// Returns the base URL of the HTTPS endpoint for this Silo
    fn base_url(&self, port: u16) -> String {
        format!("https://{}:{}", self.dns_name, port)
    }

    /// Returns the full URL to the login endpoint for this Silo
    fn login_url(&self, port: u16) -> String {
        format!(
            "{}/v1/login/{}/local",
            self.base_url(port),
            self.silo_name.as_str()
        )
    }

    /// Returns a new `ReqwestClientBuilder` that's configured to trust this
    /// client's certificate
    fn reqwest_client(&self) -> reqwest::ClientBuilder {
        let rustls_cert =
            reqwest::tls::Certificate::from_pem(&self.cert.cert.as_bytes())
                .unwrap();
        reqwest::ClientBuilder::new().add_root_certificate(rustls_cert)
    }

    /// Returns an `oxide_client::Client` that's configured to talk to this
    /// Silo's endpoint
    ///
    /// You provide the underlying `reqwest_client`.  To actually use this
    /// Silo's endpoint, use `self.reqwest_client()` to make sure the client
    /// will trust this Silo's certificate.  These methods are separated so
    /// that we can test what happens when we _don't_ trust this client's
    /// certificate.
    fn oxide_client(
        &self,
        reqwest_client: reqwest::ClientBuilder,
        resolver: Arc<CustomDnsResolver>,
        authn_mode: AuthnMode,
        port: u16,
    ) -> oxide_client::Client {
        let (header_name, header_value) = authn_mode.authn_header().unwrap();
        let mut headers = http::header::HeaderMap::new();
        headers.append(header_name, header_value);
        let reqwest_client = reqwest_client
            .default_headers(headers)
            .dns_resolver(resolver)
            .build()
            .unwrap();
        let base_url = self.base_url(port);
        oxide_client::Client::new_with_client(&base_url, reqwest_client)
    }
}
