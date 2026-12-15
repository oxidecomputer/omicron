// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::num::NonZeroU32;

use chrono::Utc;
use dropshot::test_util::ClientTestContext;
use dropshot::{HttpErrorResponseBody, ResultsPage};
use nexus_auth::authn::USER_TEST_UNPRIVILEGED;
use nexus_config::NexusConfig;
use nexus_db_queries::db::fixed_data::silo::DEFAULT_SILO;
use nexus_db_queries::db::identity::{Asset, Resource};
use nexus_test_utils::http_testing::TestResponse;
use nexus_test_utils::resource_helpers::{
    create_local_user, create_session_for_user, get_device_token,
    object_delete_error, object_get, object_put, object_put_error, test_params,
};
use nexus_test_utils::{
    http_testing::{AuthnMode, NexusRequest, RequestBuilder},
    resource_helpers::grant_iam,
};
use nexus_test_utils_macros::nexus_test;
use nexus_types::external_api::{
    device::{
        ConsoleSession, DeviceAccessToken, DeviceAccessTokenGrant,
        DeviceAccessTokenRequest, DeviceAccessTokenType, DeviceAuthRequest,
        DeviceAuthResponse, DeviceAuthVerify,
    },
    silo::{Silo, SiloAuthSettings, SiloAuthSettingsUpdate},
    user::CurrentUser,
};
use omicron_common::api::external::Nullable;
use omicron_uuid_kinds::SiloUserUuid;

use http::{StatusCode, header, method::Method};
use oxide_client::types::{FleetRole, SiloRole};
use serde::Deserialize;
use tokio::time::{Duration, sleep};
use uuid::Uuid;

type ControlPlaneTestContext =
    nexus_test_utils::ControlPlaneTestContext<omicron_nexus::Server>;

#[derive(Deserialize)]
struct OAuthError {
    error: String,
    //error_description: Option<String>,
}

#[nexus_test]
async fn test_device_auth_flow(cptestctx: &ControlPlaneTestContext) {
    let testctx = &cptestctx.external_client;

    // Trying to authenticate without a `client_id` fails.
    RequestBuilder::new(testctx, Method::POST, "/device/auth")
        .allow_non_dropshot_errors()
        .expect_status(Some(StatusCode::BAD_REQUEST))
        .execute()
        .await
        .expect("failed to reject device auth start without client_id");

    let client_id = Uuid::new_v4();
    // note that this exercises ttl_seconds being omitted from the body because
    // it's URL encoded, so None means it's omitted
    let authn_params = DeviceAuthRequest { client_id, ttl_seconds: None };

    // Using a JSON encoded body fails.
    RequestBuilder::new(testctx, Method::POST, "/device/auth")
        .allow_non_dropshot_errors()
        .body(Some(&authn_params))
        .expect_status(Some(StatusCode::BAD_REQUEST))
        .execute()
        .await
        .expect("failed to reject JSON encoded body");

    // Start a device authentication flow using a correctly encoded body.
    let auth_response: DeviceAuthResponse =
        RequestBuilder::new(testctx, Method::POST, "/device/auth")
            .allow_non_dropshot_errors()
            .body_urlencoded(Some(&authn_params))
            .expect_status(Some(StatusCode::OK))
            .execute()
            .await
            .expect("failed to start client authentication flow")
            .parsed_body()
            .expect("client authentication response");

    // Sanity-check the response.
    let device_code = auth_response.device_code;
    let user_code = auth_response.user_code;
    assert!(auth_response.verification_uri.ends_with("/device/verify"));
    assert_eq!(auth_response.expires_in, 300);

    // Unauthenticated requests to the verification page redirect to login.
    RequestBuilder::new(testctx, Method::GET, "/device/verify")
        .expect_status(Some(StatusCode::FOUND))
        .expect_response_header(
            header::LOCATION,
            &format!(
                "/login/{}/local?redirect_uri=%2Fdevice%2Fverify",
                cptestctx.silo_name
            ),
        )
        .execute()
        .await
        .expect("failed to redirect to login on auth failure");

    // Authenticated requests get the console verification page.
    assert!(
        NexusRequest::object_get(testctx, "/device/verify")
            .console_asset()
            .authn_as(AuthnMode::PrivilegedUser)
            .execute()
            .await
            .expect("failed to get verification page")
            .body
            .starts_with(b"<html>")
    );

    let confirm_params = DeviceAuthVerify { user_code };

    // Confirmation must be authenticated.
    RequestBuilder::new(testctx, Method::POST, "/device/confirm")
        .allow_non_dropshot_errors()
        .body(Some(&confirm_params))
        .expect_status(Some(StatusCode::UNAUTHORIZED))
        .execute()
        .await
        .expect("failed to 401 on unauthed confirmation");

    let token_params = DeviceAccessTokenRequest {
        grant_type: "urn:ietf:params:oauth:grant-type:device_code".to_string(),
        device_code,
        client_id,
    };

    // A client polling for a token gets an OAuth error until confirmation.
    let error: OAuthError =
        RequestBuilder::new(testctx, Method::POST, "/device/token")
            .allow_non_dropshot_errors()
            .body_urlencoded(Some(&token_params))
            .expect_status(Some(StatusCode::BAD_REQUEST))
            .execute()
            .await
            .expect("failed to get OAuth error on unconfirmed token request")
            .parsed_body()
            .expect("failed to deserialize OAuth error");
    assert_eq!(&error.error, "authorization_pending");

    // Check tokens before creating the device token
    assert_eq!(get_tokens_priv(testctx).await.len(), 0);
    assert_eq!(get_tokens_unpriv(testctx).await.len(), 0);

    // Authenticated confirmation should succeed.
    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&confirm_params))
            .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(AuthnMode::UnprivilegedUser)
    .execute()
    .await
    .expect("failed to confirm");

    // A different client cannot use this granted code. This must not consume
    // the code or prevent the rightful client from redeeming it later.
    let wrong_client_response = device_token_poll_response(
        testctx,
        token_params.device_code.clone(),
        Uuid::new_v4(),
    )
    .await;
    assert_eq!(wrong_client_response.status, StatusCode::BAD_REQUEST);
    let wrong_client_error: OAuthError = wrong_client_response
        .parsed_body()
        .expect("failed to deserialize wrong-client OAuth error");
    assert_eq!(wrong_client_error.error, "authorization_pending");

    // Token should be granted after confirmation.
    let token: DeviceAccessTokenGrant = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/token")
            .allow_non_dropshot_errors()
            .body_urlencoded(Some(&token_params))
            .expect_status(Some(StatusCode::OK)),
    )
    .authn_as(AuthnMode::UnprivilegedUser)
    .execute()
    .await
    .expect("failed to get token")
    .parsed_body()
    .expect("failed to deserialize token response");

    assert_eq!(token.token_type, DeviceAccessTokenType::Bearer);
    assert_eq!(token.access_token.len(), 52);
    assert!(token.access_token.starts_with("oxide-token-"));

    // A successful redemption consumes the device code. Replaying it must not
    // return the bearer token again.
    let replay_response = device_token_poll_response(
        testctx,
        token_params.device_code.clone(),
        client_id,
    )
    .await;
    assert_eq!(replay_response.status, StatusCode::BAD_REQUEST);
    let replay_error: OAuthError = replay_response
        .parsed_body()
        .expect("failed to deserialize replay OAuth error");
    assert_eq!(replay_error.error, "invalid_grant");

    // Check token list endpoints after creating the device token
    assert_eq!(get_tokens_priv(testctx).await.len(), 0);
    let tokens_unpriv_after = get_tokens_unpriv(testctx).await;
    assert_eq!(tokens_unpriv_after.len(), 1);
    assert_eq!(tokens_unpriv_after[0].id, token.token_id);
    assert_eq!(token.time_expires, None);
    assert_eq!(tokens_unpriv_after[0].time_expires, None);

    // now make a request with the token. it 403s because unpriv user has no
    // roles
    project_list(&testctx, &token.access_token, StatusCode::FORBIDDEN)
        .await
        .expect("projects list should 403 with no roles");

    // make sure it also fails with a nonsense token
    project_list(&testctx, "oxide-token-xyz", StatusCode::UNAUTHORIZED)
        .await
        .expect("projects list should 403 with nonsense token");

    // grant unprivileged user silo viewer so they can fetch the projects
    grant_iam(
        testctx,
        &format!("/v1/system/silos/{}", DEFAULT_SILO.identity().name),
        SiloRole::Viewer,
        USER_TEST_UNPRIVILEGED.id(),
        AuthnMode::PrivilegedUser,
    )
    .await;

    // now make the request again and it should work
    project_list(&testctx, &token.access_token, StatusCode::OK)
        .await
        .expect("failed to get projects with token");

    let token_id = tokens_unpriv_after[0].id;

    // Priv user cannot delete unpriv's token through this endpoint by ID
    let token_url = format!("/v1/me/access-tokens/{}", token_id);
    object_delete_error(testctx, &token_url, StatusCode::NOT_FOUND).await;

    // Test deleting the token as the owner
    NexusRequest::object_delete(testctx, &token_url)
        .authn_as(AuthnMode::UnprivilegedUser)
        .execute()
        .await
        .expect("failed to delete token");

    // Verify token is gone from the list
    assert_eq!(get_tokens_unpriv(testctx).await.len(), 0);

    // Token should no longer work for API calls
    project_list(&testctx, &token.access_token, StatusCode::UNAUTHORIZED)
        .await
        .expect("deleted token should be unauthorized");

    // Trying to delete the same token again should 404
    NexusRequest::new(
        RequestBuilder::new(testctx, Method::DELETE, &token_url)
            .expect_status(Some(StatusCode::NOT_FOUND)),
    )
    .authn_as(AuthnMode::UnprivilegedUser)
    .execute()
    .await
    .expect("double delete should 404");
}

#[nexus_test]
async fn test_device_token_expiration(cptestctx: &ControlPlaneTestContext) {
    let testctx = &cptestctx.external_client;

    let settings: SiloAuthSettings =
        object_get(testctx, "/v1/auth-settings").await;
    assert_eq!(settings.device_token_max_ttl_seconds, None);

    // no tokens in the list
    assert_eq!(get_tokens_priv(testctx).await.len(), 0);

    // get a token for the privileged user. default silo max token expiration
    // is null, so tokens don't expire
    let initial_token_grant =
        get_device_token(testctx, AuthnMode::PrivilegedUser).await;
    let initial_token = initial_token_grant.access_token;

    // now there is a token in the list
    let tokens = get_tokens_priv(testctx).await;
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0].time_expires, None);
    assert_eq!(tokens[0].id, initial_token_grant.token_id);

    // test token works on project list
    project_list(&testctx, &initial_token, StatusCode::OK)
        .await
        .expect("initial token should work");

    //  passing negative or zero gives a 400
    for value in [-3, 0] {
        let error = object_put_error(
            testctx,
            "/v1/auth-settings",
            &serde_json::json!({ "device_token_max_ttl_seconds": value }),
            StatusCode::BAD_REQUEST,
        )
        .await;
        let msg = "unable to parse JSON body: \
                   device_token_max_ttl_seconds: invalid value";
        assert!(error.message.starts_with(&msg));
    }
    for value in [-3, 0] {
        let error = object_put_error(
            testctx,
            "/v1/auth-settings",
            &serde_json::json!({ "device_token_max_ttl_seconds": value }),
            StatusCode::BAD_REQUEST,
        )
        .await;
        let msg = "unable to parse JSON body: \
                   device_token_max_ttl_seconds: invalid value";
        assert!(error.message.starts_with(&msg));
    }

    // omitting the key is also a 400
    let error = object_put_error(
        testctx,
        "/v1/auth-settings",
        &serde_json::json!({}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let msg = "unable to parse JSON body: \
         missing field `device_token_max_ttl_seconds`";
    assert!(error.message.starts_with(&msg));

    // set token expiration on silo to 3 seconds
    let settings: SiloAuthSettings = object_put(
        testctx,
        "/v1/auth-settings",
        &SiloAuthSettingsUpdate {
            device_token_max_ttl_seconds: NonZeroU32::new(3).into(),
            agreement_text: Nullable(None),
        },
    )
    .await;

    assert_eq!(settings.device_token_max_ttl_seconds, Some(3));

    // might as well test the get endpoint as well
    let settings: SiloAuthSettings =
        object_get(testctx, "/v1/auth-settings").await;
    assert_eq!(settings.device_token_max_ttl_seconds, Some(3));

    // create token again (this one will have the 3-second expiration)
    let expiring_token_grant =
        get_device_token(testctx, AuthnMode::PrivilegedUser).await;

    // check that expiration time is there and in the right range
    let exp = expiring_token_grant
        .time_expires
        .expect("Expiring token should have an expiration time");
    let exp = (exp - Utc::now()).num_seconds();
    assert!(exp > 0 && exp < 5, "should be around 3 seconds from now");

    let expiring_token = expiring_token_grant.access_token;

    // use a block so we don't touch expiring_token
    {
        // now there are two tokens in the list
        let tokens = get_tokens_priv(testctx).await;
        assert_eq!(tokens.len(), 2);

        let permanent_token =
            tokens.iter().find(|t| t.time_expires.is_none()).unwrap();
        let expiring_token =
            tokens.iter().find(|t| t.time_expires.is_some()).unwrap();

        assert_eq!(permanent_token.time_expires, None);
        assert!(expiring_token.time_expires.unwrap() > Utc::now());
    }

    // immediately use token, it should work
    project_list(&testctx, &expiring_token, StatusCode::OK)
        .await
        .expect("expiring token should work immediately");

    // wait 4 seconds to ensure token has expired
    sleep(Duration::from_secs(4)).await;

    // confirm token has expired
    project_list(&testctx, &expiring_token, StatusCode::UNAUTHORIZED)
        .await
        .expect("expiring token should fail after expiration");

    // original token should still work (created before the expiration setting)
    project_list(&testctx, &initial_token, StatusCode::OK)
        .await
        .expect("initial token should still work");

    // back down to one non-expiring token
    let tokens = get_tokens_priv(testctx).await;
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0].time_expires, None);

    // now test setting the silo max TTL back to null
    let settings: SiloAuthSettings = object_put(
        testctx,
        "/v1/auth-settings",
        &SiloAuthSettingsUpdate {
            device_token_max_ttl_seconds: None.into(),
            agreement_text: Nullable(None),
        },
    )
    .await;
    assert_eq!(settings.device_token_max_ttl_seconds, None);

    let settings: SiloAuthSettings =
        object_get(testctx, "/v1/auth-settings").await;
    assert_eq!(settings.device_token_max_ttl_seconds, None);
}

// lets me stick whatever I want in this thing to be URL-encoded
#[derive(serde::Serialize)]
struct BadAuthReq {
    client_id: String,
    ttl_seconds: String,
}

/// Test that 0 and negative values for ttl_seconds give immediate 400s
#[nexus_test]
async fn test_device_token_request_ttl_invalid(
    cptestctx: &ControlPlaneTestContext,
) {
    let testctx = &cptestctx.external_client;

    let auth_response = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/auth")
            .allow_non_dropshot_errors()
            .body_urlencoded(Some(&BadAuthReq {
                client_id: Uuid::new_v4().to_string(),
                ttl_seconds: "0".to_string(),
            }))
            .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .execute()
    // .execute_and_parse_unwrap::<DeviceAuthResponse>()
    .await
    .expect("expected an Ok(TestResponse)");

    let error_body: serde_json::Value =
        serde_json::from_slice(&auth_response.body).unwrap();
    assert_eq!(
        error_body.get("message").unwrap().to_string(),
        "\"unable to parse URL-encoded body: ttl_seconds: \
         invalid value: integer `0`, expected a nonzero u32\""
    );

    let auth_response = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/auth")
            .allow_non_dropshot_errors()
            .body_urlencoded(Some(&BadAuthReq {
                client_id: Uuid::new_v4().to_string(),
                ttl_seconds: "-3".to_string(),
            }))
            .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .execute()
    // .execute_and_parse_unwrap::<DeviceAuthResponse>()
    .await
    .expect("expected an Ok(TestResponse)");

    let error_body: serde_json::Value =
        serde_json::from_slice(&auth_response.body).unwrap();
    assert_eq!(
        error_body.get("message").unwrap().to_string(),
        "\"unable to parse URL-encoded body: ttl_seconds: \
         invalid digit found in string\""
    );
}

#[nexus_test]
async fn test_device_token_request_ttl(cptestctx: &ControlPlaneTestContext) {
    let testctx = &cptestctx.external_client;

    // Set silo max TTL to 10 seconds
    let settings = SiloAuthSettingsUpdate {
        device_token_max_ttl_seconds: NonZeroU32::new(10).into(),
        agreement_text: Nullable(None),
    };
    let _: SiloAuthSettings =
        object_put(testctx, "/v1/auth-settings", &settings).await;

    // Request TTL above the max should fail at verification time
    let invalid_ttl = DeviceAuthRequest {
        client_id: Uuid::new_v4(),
        ttl_seconds: NonZeroU32::new(20), // Above the 10 second max
    };

    let auth_response = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/auth")
            .body_urlencoded(Some(&invalid_ttl))
            .expect_status(Some(StatusCode::OK)),
    )
    .execute_and_parse_unwrap::<DeviceAuthResponse>()
    .await;

    let confirm_params =
        DeviceAuthVerify { user_code: auth_response.user_code };

    // Confirmation fails because requested TTL exceeds max
    let confirm_error = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&confirm_params))
            .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute_and_parse_unwrap::<HttpErrorResponseBody>()
    .await;

    // Check that the error message mentions TTL
    assert_eq!(confirm_error.error_code, Some("InvalidRequest".to_string()));
    assert_eq!(
        confirm_error.message,
        "Requested TTL 20 seconds exceeds maximum allowed TTL \
         for this silo of 10 seconds"
    );

    // Request TTL below the max should succeed and be used
    let valid_ttl = DeviceAuthRequest {
        client_id: Uuid::new_v4(),
        ttl_seconds: NonZeroU32::new(3), // Below the 10 second max
    };

    let auth_response = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/auth")
            .body_urlencoded(Some(&valid_ttl))
            .expect_status(Some(StatusCode::OK)),
    )
    .execute_and_parse_unwrap::<DeviceAuthResponse>()
    .await;

    let device_code = auth_response.device_code;
    let user_code = auth_response.user_code;
    let confirm_params = DeviceAuthVerify { user_code };

    // this time will be pretty close to the now() used on the server when
    // calculating expiration time
    let t0 = Utc::now();

    // Confirmation should succeed
    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&confirm_params))
            .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute()
    .await
    .expect("failed to confirm");

    let token_params = DeviceAccessTokenRequest {
        grant_type: "urn:ietf:params:oauth:grant-type:device_code".to_string(),
        device_code,
        client_id: valid_ttl.client_id,
    };

    // Get the token
    let token_grant = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/token")
            .allow_non_dropshot_errors()
            .body_urlencoded(Some(&token_params))
            .expect_status(Some(StatusCode::OK)),
    )
    .authn_as(AuthnMode::PrivilegedUser)
    .execute_and_parse_unwrap::<DeviceAccessTokenGrant>()
    .await;

    // Verify the token has roughly the correct expiration time. One second
    // threshold is sufficient to confirm it's not getting the silo max of 10
    // seconds. Locally, I saw diffs as low as 14ms.
    let tokens = get_tokens_priv(testctx).await;
    let time_expires = tokens[0].time_expires.unwrap();
    let expected_expires = t0 + Duration::from_secs(3);
    let diff_ms = (time_expires - expected_expires).num_milliseconds().abs();
    assert!(diff_ms <= 1000, "time diff was {diff_ms} ms. should be near zero");

    // Token should work initially
    project_list(&testctx, &token_grant.access_token, StatusCode::OK)
        .await
        .expect("token should work initially");

    // Wait for token to expire
    sleep(Duration::from_secs(4)).await;

    // Token is expired
    project_list(&testctx, &token_grant.access_token, StatusCode::UNAUTHORIZED)
        .await
        .expect("token should be expired");
}

/// Verifies that device tokens created without specifying TTL are automatically
/// clamped to the authenticating token's expiration time.
#[nexus_test]
async fn test_device_token_clamps_to_auth_token_when_no_ttl_specified(
    cptestctx: &ControlPlaneTestContext,
) {
    let testctx = &cptestctx.external_client;

    // Set silo max TTL to 15 seconds
    let _: SiloAuthSettings = object_put(
        testctx,
        "/v1/auth-settings",
        &SiloAuthSettingsUpdate {
            device_token_max_ttl_seconds: NonZeroU32::new(15).into(),
            agreement_text: Nullable(None),
        },
    )
    .await;

    let client_id = Uuid::new_v4();

    // Create an initial token with 8 second TTL
    let (initial_token_grant, initial_confirm_time) =
        create_and_confirm_device_auth(
            testctx,
            client_id,
            NonZeroU32::new(8),
            AuthnMode::PrivilegedUser,
        )
        .await;

    let initial_token = initial_token_grant.access_token;
    let initial_expiration = initial_token_grant.time_expires.unwrap();

    // Verify initial token expires in roughly 8 seconds
    let initial_ttl_secs =
        (initial_expiration - initial_confirm_time).num_seconds();
    assert!(
        7 <= initial_ttl_secs && initial_ttl_secs <= 9,
        "initial token should expire in ~8 seconds, got {initial_ttl_secs}"
    );

    // Create a new token WITHOUT specifying TTL, using the initial token as auth.
    // This should succeed with the new token's expiration clamped to the auth token's expiration.
    let (clamped_token_grant, _) = create_and_confirm_device_auth(
        testctx,
        client_id,
        None, // No TTL specified
        AuthnMode::DeviceToken(initial_token),
    )
    .await;

    let clamped_expiration = clamped_token_grant.time_expires.unwrap();

    // The new token should be clamped to the initial token's expiration
    let time_diff_ms =
        (clamped_expiration - initial_expiration).num_milliseconds().abs();

    assert!(
        time_diff_ms <= 1000,
        "clamped token expiration should match initial token expiration. \
         Initial: {initial_expiration}, Clamped: {clamped_expiration}, \
         Diff: {time_diff_ms}ms"
    );
}

/// Verifies that device tokens created with explicit TTL exceeding the authenticating
/// token's remaining lifetime are rejected with a 400 error.
#[nexus_test]
async fn test_device_token_cannot_exceed_auth_token_expiration(
    cptestctx: &ControlPlaneTestContext,
) {
    let testctx = &cptestctx.external_client;

    // Set silo max TTL to 15 seconds
    let _: SiloAuthSettings = object_put(
        testctx,
        "/v1/auth-settings",
        &SiloAuthSettingsUpdate {
            device_token_max_ttl_seconds: NonZeroU32::new(15).into(),
            agreement_text: Nullable(None),
        },
    )
    .await;

    let client_id = Uuid::new_v4();

    // Create an initial token with 8 second TTL
    let (initial_token_grant, initial_confirm_time) =
        create_and_confirm_device_auth(
            testctx,
            client_id,
            NonZeroU32::new(8),
            AuthnMode::PrivilegedUser,
        )
        .await;

    let initial_token = initial_token_grant.access_token;
    let initial_expiration = initial_token_grant.time_expires.unwrap();

    // Verify initial token expires in roughly 8 seconds
    let initial_ttl_secs =
        (initial_expiration - initial_confirm_time).num_seconds();
    assert!(
        7 <= initial_ttl_secs && initial_ttl_secs <= 9,
        "initial token should expire in ~8 seconds, got {initial_ttl_secs}"
    );

    // Try to create a new token with 12 second TTL using the initial token as auth.
    // This should fail because 12 seconds exceeds the ~8 seconds remaining on the auth token.
    let exceeding_ttl_request =
        DeviceAuthRequest { client_id, ttl_seconds: NonZeroU32::new(12) };

    let auth_response = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/auth")
            .body_urlencoded(Some(&exceeding_ttl_request))
            .expect_status(Some(StatusCode::OK)),
    )
    .execute_and_parse_unwrap::<DeviceAuthResponse>()
    .await;

    // Attempting to confirm with the initial token should fail
    let error = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&DeviceAuthVerify {
                user_code: auth_response.user_code,
            }))
            .header(header::AUTHORIZATION, format!("Bearer {initial_token}"))
            .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .execute_and_parse_unwrap::<HttpErrorResponseBody>()
    .await;

    assert!(error.message.contains("Requested token TTL would exceed"));
}

/// Verifies that tokens confirmed with session-based authentication do NOT
/// have clamped TTLs. Session tokens allow the full silo max TTL to be used
/// regardless of session expiration.
#[nexus_test]
async fn test_session_auth_does_not_clamp_device_token_ttl(
    cptestctx: &ControlPlaneTestContext,
) {
    let testctx = &cptestctx.external_client;

    // Get the silo for the privileged user
    let me = object_get::<CurrentUser>(testctx, "/v1/me").await;
    let silo_name = me.silo_name.as_str();

    // Set silo max TTL to 15 seconds
    let _: SiloAuthSettings = object_put(
        testctx,
        "/v1/auth-settings",
        &SiloAuthSettingsUpdate {
            device_token_max_ttl_seconds: NonZeroU32::new(15).into(),
            agreement_text: Nullable(None),
        },
    )
    .await;

    // Create a local user and get a session token
    let silo_url = format!("/v1/system/silos/{silo_name}");
    let test_silo: Silo = object_get(testctx, &silo_url).await;
    let _test_user = create_local_user(
        testctx,
        &test_silo,
        &"session-test-user".parse().unwrap(),
        test_params::UserPassword::Password("test-password".to_string()),
    )
    .await;

    let session_token = create_session_for_user(
        testctx,
        silo_name,
        "session-test-user",
        "test-password",
    )
    .await;

    let client_id = Uuid::new_v4();

    // Test 1: Session auth with explicit TTL = silo max (15 seconds)
    let (token_with_ttl, confirm_time_with_ttl) =
        create_and_confirm_device_auth(
            testctx,
            client_id,
            NonZeroU32::new(15),
            AuthnMode::Session(session_token.clone()),
        )
        .await;

    // Verify token gets full silo max (15 seconds), not clamped by session
    let expiration_with_ttl = token_with_ttl.time_expires.unwrap();
    let ttl_secs = (expiration_with_ttl - confirm_time_with_ttl).num_seconds();
    assert!(
        14 <= ttl_secs && ttl_secs <= 16,
        "should be full silo max (~15 seconds), got {ttl_secs}"
    );

    // Test 2: Session auth with no TTL specified - should also get silo max
    let (token_no_ttl, confirm_time_no_ttl) = create_and_confirm_device_auth(
        testctx,
        client_id,
        None,
        AuthnMode::Session(session_token),
    )
    .await;

    // When no TTL is specified with session auth, token still gets full silo max
    let expiration_no_ttl = token_no_ttl.time_expires.unwrap();
    let ttl_secs_no_ttl =
        (expiration_no_ttl - confirm_time_no_ttl).num_seconds();
    assert!(
        14 <= ttl_secs_no_ttl && ttl_secs_no_ttl <= 16,
        "should be silo max (~15 seconds), got {ttl_secs_no_ttl}"
    );
}

#[nexus_test]
async fn test_admin_logout_deletes_tokens_and_sessions(
    cptestctx: &ControlPlaneTestContext,
) {
    let testctx = &cptestctx.external_client;

    let silo_name = cptestctx.silo_name.as_str();
    // create users so we can have user IDs to pass to authn_as
    let silo_url = format!("/v1/system/silos/{}", silo_name);
    let test_suite_silo: Silo = object_get(testctx, &silo_url).await;
    let user1 = create_local_user(
        testctx,
        &test_suite_silo,
        &"user1".parse().unwrap(),
        test_params::UserPassword::Password("password1".to_string()),
    )
    .await;
    let user2 = create_local_user(
        testctx,
        &test_suite_silo,
        &"user2".parse().unwrap(),
        test_params::UserPassword::LoginDisallowed,
    )
    .await;

    // no tokens or sessions for user 1 yet
    let tokens = list_user_tokens(testctx, user1.id).await;
    assert!(tokens.is_empty());
    let sessions = list_user_sessions(testctx, user1.id).await;
    assert!(sessions.is_empty());

    // create a token and session for user1
    get_device_token(testctx, AuthnMode::SiloUser(user1.id)).await;
    create_session_for_user(testctx, silo_name, "user1", "password1").await;

    // now there is a token and session for user1
    let tokens = list_user_tokens(testctx, user1.id).await;
    assert_eq!(tokens.len(), 1);
    let sessions = list_user_sessions(testctx, user1.id).await;
    assert_eq!(sessions.len(), 1);

    let logout_url = format!("/v1/users/{}/logout", user1.id);

    // user 2 cannot hit the logout endpoint for user 1
    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, &logout_url)
            .body(Some(&serde_json::json!({})))
            .expect_status(Some(StatusCode::FORBIDDEN)),
    )
    .authn_as(AuthnMode::SiloUser(user2.id))
    .execute()
    .await
    .expect("User has no perms, can't delete another user's tokens");

    let tokens = list_user_tokens(testctx, user1.id).await;
    assert_eq!(tokens.len(), 1);
    let sessions = list_user_sessions(testctx, user1.id).await;
    assert_eq!(sessions.len(), 1);

    // user 1 can hit the logout endpoint for themselves
    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, &logout_url)
            .body(Some(&serde_json::json!({})))
            .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(AuthnMode::SiloUser(user1.id))
    .execute()
    .await
    .expect("User 1 should be able to delete their own tokens");

    let tokens = list_user_tokens(testctx, user1.id).await;
    assert!(tokens.is_empty());
    let sessions = list_user_sessions(testctx, user1.id).await;
    assert!(sessions.is_empty());

    // create another couple of tokens and sessions for user1
    get_device_token(testctx, AuthnMode::SiloUser(user1.id)).await;
    get_device_token(testctx, AuthnMode::SiloUser(user1.id)).await;
    create_session_for_user(testctx, silo_name, "user1", "password1").await;
    create_session_for_user(testctx, silo_name, "user1", "password1").await;

    let tokens = list_user_tokens(testctx, user1.id).await;
    assert_eq!(tokens.len(), 2);
    let sessions = list_user_sessions(testctx, user1.id).await;
    assert_eq!(sessions.len(), 2);

    // make user 2 fleet admin to show that fleet admin does not inherit
    // the appropriate role due to being fleet admin alone
    grant_iam(
        testctx,
        "/v1/system",
        FleetRole::Admin,
        user2.id,
        AuthnMode::PrivilegedUser,
    )
    .await;

    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, &logout_url)
            .body(Some(&serde_json::json!({})))
            .expect_status(Some(StatusCode::FORBIDDEN)),
    )
    .authn_as(AuthnMode::SiloUser(user2.id))
    .execute()
    .await
    .expect("Fleet admin is not sufficient to delete another user's tokens");

    let tokens = list_user_tokens(testctx, user1.id).await;
    assert_eq!(tokens.len(), 2);
    let sessions = list_user_sessions(testctx, user1.id).await;
    assert_eq!(sessions.len(), 2);

    // make user 2 a silo admin so they can delete user 1's tokens
    grant_iam(
        testctx,
        &silo_url,
        SiloRole::Admin,
        user2.id,
        AuthnMode::PrivilegedUser,
    )
    .await;

    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, &logout_url)
            .body(Some(&serde_json::json!({})))
            .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(AuthnMode::SiloUser(user1.id))
    .execute()
    .await
    .expect("Silo admin should be able to delete user 1's tokens");

    // they're gone!
    let tokens = list_user_tokens(testctx, user1.id).await;
    assert!(tokens.is_empty());
    let sessions = list_user_sessions(testctx, user1.id).await;
    assert!(sessions.is_empty());
}

/// `/device/token` must return `expired_token` once the request timeout
/// elapses, whether the user confirmed the request in time or after it
/// expired. It is a little unfortunate to have to test this by reaching
/// into the DB and backdating the code, but the alternatives all seemed
/// too heavy.
#[nexus_test]
async fn test_device_code_expires_with_request(
    cptestctx: &ControlPlaneTestContext,
) {
    use async_bb8_diesel::AsyncRunQueryDsl;
    use diesel::prelude::*;
    use nexus_db_schema::schema::{device_access_token, device_auth_request};

    let testctx = &cptestctx.external_client;
    let datastore = cptestctx.server.server_context().nexus.datastore();
    let expired_at = Utc::now() - chrono::TimeDelta::seconds(1);
    let requested_at = |expires_in: u16| {
        expired_at - chrono::TimeDelta::seconds(expires_in.into())
    };

    // Case 1: user confirms in time, then the request timeout elapses before
    // the client polls `/device/token`.
    let client_id = Uuid::new_v4();
    let auth_response = device_auth_request(testctx, client_id, None).await;

    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&DeviceAuthVerify {
                user_code: auth_response.user_code,
            }))
            .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(AuthnMode::UnprivilegedUser)
    .execute()
    .await
    .expect("failed to confirm device auth");

    // Backdate `time_requested` so the device code has aged past its timeout.
    let updated = diesel::update(device_access_token::table)
        .filter(device_access_token::client_id.eq(client_id))
        .filter(
            device_access_token::device_code
                .eq(auth_response.device_code.clone()),
        )
        .set(
            device_access_token::time_requested
                .eq(requested_at(auth_response.expires_in)),
        )
        .execute_async(&*datastore.pool_connection_for_tests().await.unwrap())
        .await
        .unwrap();
    assert_eq!(updated, 1);

    assert_device_code_expired(
        testctx,
        client_id,
        auth_response.device_code.clone(),
    )
    .await;
    // The first expired poll marks the code used; the next should still
    // report expired_token rather than invalid_grant.
    assert_device_code_expired(testctx, client_id, auth_response.device_code)
        .await;

    // Case 2: request expires before the user confirms. Confirmation fails,
    // and `/device/token` reports `expired_token`.
    let client_id = Uuid::new_v4();
    let auth_response = device_auth_request(testctx, client_id, None).await;

    // Backdate the pending request so it expires before confirmation. Keep
    // its creation and expiry timestamps `expires_in` seconds apart.
    let updated = diesel::update(device_auth_request::table)
        .filter(
            device_auth_request::user_code.eq(auth_response.user_code.clone()),
        )
        .set((
            device_auth_request::time_created
                .eq(requested_at(auth_response.expires_in)),
            device_auth_request::time_expires.eq(expired_at),
        ))
        .execute_async(&*datastore.pool_connection_for_tests().await.unwrap())
        .await
        .unwrap();
    assert_eq!(updated, 1);

    let confirm_error = NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&DeviceAuthVerify {
                user_code: auth_response.user_code,
            }))
            .expect_status(Some(StatusCode::BAD_REQUEST)),
    )
    .authn_as(AuthnMode::UnprivilegedUser)
    .execute_and_parse_unwrap::<HttpErrorResponseBody>()
    .await;
    assert_eq!(confirm_error.message, "device authorization request expired");

    assert_device_code_expired(testctx, client_id, auth_response.device_code)
        .await;
}

async fn assert_device_code_expired(
    testctx: &ClientTestContext,
    client_id: Uuid,
    device_code: String,
) {
    let response =
        device_token_poll_response(testctx, device_code, client_id).await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    let error: OAuthError =
        response.parsed_body().expect("failed to parse OAuth error");
    assert_eq!(error.error, "expired_token");
}

/// Two simultaneous polls for one confirmed code must have exactly one
/// successful response; the other poll must be rejected as a replay.
#[nexus_test]
async fn test_device_code_concurrent_redemption_is_single_use(
    cptestctx: &ControlPlaneTestContext,
) {
    let testctx = &cptestctx.external_client;
    let client_id = Uuid::new_v4();
    let auth_response = device_auth_request(testctx, client_id, None).await;

    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&DeviceAuthVerify {
                user_code: auth_response.user_code,
            }))
            .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(AuthnMode::UnprivilegedUser)
    .execute()
    .await
    .expect("failed to confirm device auth");

    let (response_a, response_b) = tokio::join!(
        device_token_poll_response(
            testctx,
            auth_response.device_code.clone(),
            client_id,
        ),
        device_token_poll_response(
            testctx,
            auth_response.device_code,
            client_id,
        ),
    );

    let successful_responses = [&response_a, &response_b]
        .into_iter()
        .filter(|response| response.status == StatusCode::OK)
        .count();
    assert_eq!(successful_responses, 1);

    let rejected_response = if response_a.status == StatusCode::BAD_REQUEST {
        &response_a
    } else {
        &response_b
    };
    assert_eq!(rejected_response.status, StatusCode::BAD_REQUEST);
    let error: OAuthError = rejected_response
        .parsed_body()
        .expect("failed to deserialize concurrent replay error");
    assert_eq!(error.error, "invalid_grant");
}

// Strictly speaking, this is not about device auth at all, but we need the
// lovely helpers we've defined in this file to make things convenient. This
// suggests we could stand to reorganize or rename some test files.

#[tokio::test]
async fn test_session_list_excludes_expired() {
    // Test with default TTL - session should not be expired
    test_session_list_with_config(&|_config| (), 1).await;

    // Test with idle TTL = 0 - session should be expired immediately
    test_session_list_with_config(
        &|config| {
            config.pkg.console.session_idle_timeout_minutes = 0;
        },
        0,
    )
    .await;

    // Test with abs TTL = 0 - session should be expired immediately
    test_session_list_with_config(
        &|config| {
            config.pkg.console.session_absolute_timeout_minutes = 0;
        },
        0,
    )
    .await;
}

/// Set up a test context with the given config, create a user in the test suite
/// silo, and create a session, and assert about the length of the session list
async fn test_session_list_with_config(
    modify_config: &dyn Fn(&mut NexusConfig) -> (),
    expected_sessions: usize,
) {
    let cptestctx = nexus_test_utils::ControlPlaneBuilder::new(
        "test_session_list_excludes_expired",
    )
    .customize_nexus_config(modify_config)
    .start::<omicron_nexus::Server>()
    .await;
    let testctx = &cptestctx.external_client;

    let silo_name = cptestctx.silo_name.as_str();
    let silo_url = format!("/v1/system/silos/{}", silo_name);
    let test_suite_silo: Silo = object_get(testctx, &silo_url).await;
    let user1 = create_local_user(
        testctx,
        &test_suite_silo,
        &"user1".parse().unwrap(),
        test_params::UserPassword::Password("password1".to_string()),
    )
    .await;

    let sessions = list_user_sessions(testctx, user1.id).await;
    assert!(sessions.is_empty());

    create_session_for_user(testctx, silo_name, "user1", "password1").await;

    let sessions = list_user_sessions(&testctx, user1.id).await;

    assert_eq!(
        sessions.len(),
        expected_sessions,
        "Expected session list to have {expected_sessions} items"
    );

    cptestctx.teardown().await; // important!
}

async fn get_tokens_priv(
    testctx: &ClientTestContext,
) -> Vec<DeviceAccessToken> {
    NexusRequest::object_get(testctx, "/v1/me/access-tokens")
        .authn_as(AuthnMode::PrivilegedUser)
        .execute_and_parse_unwrap::<ResultsPage<DeviceAccessToken>>()
        .await
        .items
}

async fn list_user_tokens(
    testctx: &ClientTestContext,
    user_id: SiloUserUuid,
) -> Vec<DeviceAccessToken> {
    NexusRequest::object_get(testctx, "/v1/me/access-tokens")
        .authn_as(AuthnMode::SiloUser(user_id))
        .execute_and_parse_unwrap::<ResultsPage<DeviceAccessToken>>()
        .await
        .items
}

async fn list_user_sessions(
    testctx: &ClientTestContext,
    user_id: SiloUserUuid,
) -> Vec<ConsoleSession> {
    let url = format!("/v1/users/{}/sessions", user_id);
    NexusRequest::object_get(testctx, &url)
        .authn_as(AuthnMode::SiloUser(user_id))
        .execute_and_parse_unwrap::<ResultsPage<ConsoleSession>>()
        .await
        .items
}

/// Create a device auth request, confirm it with the given auth, and fetch the
/// resulting token. Returns the token grant and confirmation time.
async fn create_and_confirm_device_auth(
    testctx: &ClientTestContext,
    client_id: Uuid,
    ttl_seconds: Option<NonZeroU32>,
    confirm_auth: AuthnMode,
) -> (DeviceAccessTokenGrant, chrono::DateTime<Utc>) {
    // note only confirm requires auth. initial request and token fetch don't
    let auth_response =
        device_auth_request(testctx, client_id, ttl_seconds).await;

    let confirmation_time = Utc::now();

    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/confirm")
            .body(Some(&DeviceAuthVerify {
                user_code: auth_response.user_code,
            }))
            .expect_status(Some(StatusCode::NO_CONTENT)),
    )
    .authn_as(confirm_auth)
    .execute()
    .await
    .expect("failed to confirm device auth");

    let token_grant =
        fetch_device_token(testctx, auth_response.device_code, client_id).await;

    (token_grant, confirmation_time)
}

async fn device_auth_request(
    testctx: &ClientTestContext,
    client_id: Uuid,
    ttl_seconds: Option<NonZeroU32>,
) -> DeviceAuthResponse {
    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/auth")
            .body_urlencoded(Some(&DeviceAuthRequest {
                client_id,
                ttl_seconds,
            }))
            .expect_status(Some(StatusCode::OK)),
    )
    .execute_and_parse_unwrap::<DeviceAuthResponse>()
    .await
}

async fn fetch_device_token(
    testctx: &ClientTestContext,
    device_code: String,
    client_id: Uuid,
) -> DeviceAccessTokenGrant {
    NexusRequest::new(
        RequestBuilder::new(testctx, Method::POST, "/device/token")
            .allow_non_dropshot_errors()
            .body_urlencoded(Some(&DeviceAccessTokenRequest {
                grant_type: "urn:ietf:params:oauth:grant-type:device_code"
                    .to_string(),
                device_code,
                client_id,
            }))
            .expect_status(Some(StatusCode::OK)),
    )
    .execute_and_parse_unwrap::<DeviceAccessTokenGrant>()
    .await
}

async fn device_token_poll_response(
    testctx: &ClientTestContext,
    device_code: String,
    client_id: Uuid,
) -> TestResponse {
    RequestBuilder::new(testctx, Method::POST, "/device/token")
        .allow_non_dropshot_errors()
        .body_urlencoded(Some(&DeviceAccessTokenRequest {
            grant_type: "urn:ietf:params:oauth:grant-type:device_code"
                .to_string(),
            device_code,
            client_id,
        }))
        .execute()
        .await
        .expect("failed to poll for device token")
}

async fn get_tokens_unpriv(
    testctx: &ClientTestContext,
) -> Vec<DeviceAccessToken> {
    NexusRequest::object_get(testctx, "/v1/me/access-tokens")
        .authn_as(AuthnMode::UnprivilegedUser)
        .execute_and_parse_unwrap::<ResultsPage<DeviceAccessToken>>()
        .await
        .items
}

async fn project_list(
    testctx: &ClientTestContext,
    token: &str,
    status: StatusCode,
) -> Result<TestResponse, anyhow::Error> {
    RequestBuilder::new(testctx, Method::GET, "/v1/projects")
        .header(header::AUTHORIZATION, format!("Bearer {}", token))
        .expect_status(Some(status))
        .execute()
        .await
}
