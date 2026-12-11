// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The stable, versioned commissioning API served by wicketd.
//!
//! This is a small surface intended for the rack commissioning tool (rkdeploy).

use dropshot::{
    HttpError, HttpResponseOk, HttpResponseUpdatedNoContent, Path,
    RequestContext, StreamingBody, TypedBody,
};
use dropshot_api_manager_types::api_versions;
use slog_error_chain::InlineErrorChain;
use wicketd_commission_types_versions::{latest, v1, v2, v3, v4, v5};

// NOTE: The commission API is server-side versioned, but changing it requires
// coordinating with rkdeploy (it must stay on the oldest version supported
// across all Omicron versions it targets.) So it's worth not revising this API
// too frequently.
api_versions!([
    // WHEN CHANGING THE API (part 1 of 2):
    //
    // +- Pick a new semver and define it in the list below.  The list MUST
    // |  remain sorted, which generally means that your version should go at
    // |  the very top.
    // |
    // |  Duplicate this line, uncomment the *second* copy, update that copy for
    // |  your new API version, and leave the first copy commented out as an
    // |  example for the next person.
    // v
    // (next_int, IDENT),
    (8, ABORT_UPDATE),
    (7, TRUST_QUORUM_MEMBERS),
    (6, UPDATE_PROGRESS_REPOSITORY),
    (5, MULTIRACK_JOIN),
    (4, UPDATE_ELAPSED),
    (3, BGP_PEER_SRC_ADDR),
    (2, FULL_SERVICE_IP_POOL_DETAILS),
    (1, INITIAL),
]);

// WHEN CHANGING THE API (part 2 of 2):
//
// The call to `api_versions!` above defines constants of type
// `semver::Version` that you can use in your Dropshot API definition to specify
// the version when a particular endpoint was added or removed.  For example, if
// you used:
//
//     (2, ADD_FOOBAR)
//
// Then you could use `VERSION_ADD_FOOBAR` as the version in which endpoints
// were added or removed.

/// Full release repositories are currently (2026) well over 1 GiB and continue
/// to grow.
const PUT_REPOSITORY_MAX_BYTES: usize = 4 * 1024 * 1024 * 1024;

#[dropshot::api_description]
pub trait WicketdCommissionApi {
    type Context;

    /// Get inventory of all service processors and transceivers visible to wicketd
    ///
    /// The switch transceiver (optical module) inventory is read independently
    /// of MGS.
    ///
    /// Until wicketd has retrieved the service-processor list from MGS, this
    /// request blocks and then returns a 503. Once it has, requests are served
    /// immediately from wicketd's cache, so a 200 does not imply the inventory
    /// is populated: `sps` may be empty, or may hold service processors whose
    /// `state` is `not_read`, while wicketd's first poll of them is still in
    /// flight. Callers should wait until the data their need is present rather
    /// than assume that a 200 is a complete picture.
    ///
    /// If `force_refresh` is non-empty, the request instead waits for the
    /// listed SPs to report fresh data, and returns a 503 if they do not
    /// respond within the server-side timeout. A non-empty `force_refresh`
    /// also forces a single rack-wide ignition refresh and waits for that too,
    /// so such a request can time out on the ignition fetch rather than on any
    /// of the listed SPs.
    ///
    /// Returns 400 if any SP listed in `force_refresh` is unknown.
    #[endpoint {
        // POST mostly because GET-with-body has somewhat spotty support. In
        // principle this is somewhere between GET and POST.
        method = POST,
        path = "/inventory",
    }]
    async fn get_inventory(
        rqctx: RequestContext<Self::Context>,
        params: TypedBody<latest::inventory::InventoryParams>,
    ) -> Result<HttpResponseOk<latest::inventory::Inventory>, HttpError>;

    /// Report the physical location (switch and sled) wicketd is running at
    ///
    /// Returns 503 if the location is not yet known (typically because
    /// wicketd hasn't been able to connect to MGS).
    #[endpoint {
        method = GET,
        path = "/location",
    }]
    async fn get_location(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<HttpResponseOk<latest::inventory::LocationInfo>, HttpError>;

    /// List sleds whose state has been read from MGS, and their bootstrap-network addresses
    ///
    /// The response also reports bootstrap-network peers that could not be
    /// matched to any sled in the MGS inventory.
    #[endpoint {
        method = GET,
        path = "/bootstrap-sleds",
    }]
    async fn get_bootstrap_sleds(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<
        HttpResponseOk<latest::inventory::GetBootstrapSledsResponse>,
        HttpError,
    >;

    /// Describe the TUF repository currently held by wicketd
    #[endpoint {
        method = GET,
        path = "/repository",
    }]
    async fn get_repository(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<HttpResponseOk<latest::update::RepositoryDescription>, HttpError>;

    /// Upload a TUF repository to wicketd
    ///
    /// At any given time, wicketd holds at most one TUF repository, extracted
    /// to ephemeral storage; any previously-uploaded repository is discarded.
    /// This request is rejected with a 400 while any MUPdate is in progress. A
    /// successful upload clears all update progress state, so a subsequent
    /// `GET /update-progress` returns an empty set of current updates.
    #[endpoint {
        method = PUT,
        path = "/repository",
        request_body_max_bytes = PUT_REPOSITORY_MAX_BYTES,
    }]
    async fn put_repository(
        rqctx: RequestContext<Self::Context>,
        body: StreamingBody,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError>;

    /// Report the uploaded system version and the progress of every MUPdate
    #[endpoint {
        method = GET,
        path = "/update-progress",
        versions = VERSION_UPDATE_PROGRESS_REPOSITORY..,
    }]
    async fn get_update_progress(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<
        HttpResponseOk<latest::update::GetUpdateProgressResponse>,
        HttpError,
    >;

    /// Report the progress of every MUPdate
    #[endpoint {
        operation_id = "get_update_progress",
        method = GET,
        path = "/update-progress",
        versions = VERSION_UPDATE_ELAPSED..VERSION_UPDATE_PROGRESS_REPOSITORY,
    }]
    async fn get_update_progress_v4(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<HttpResponseOk<v4::update::GetUpdateProgressResponse>, HttpError>
    {
        Ok(Self::get_update_progress(rqctx)
            .await?
            .map(v4::update::GetUpdateProgressResponse::from))
    }

    #[endpoint {
        operation_id = "get_update_progress",
        method = GET,
        path = "/update-progress",
        versions = ..VERSION_UPDATE_ELAPSED,
    }]
    async fn get_update_progress_v1(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<HttpResponseOk<v1::update::GetUpdateProgressResponse>, HttpError>
    {
        Ok(Self::get_update_progress_v4(rqctx)
            .await?
            .map(v1::update::GetUpdateProgressResponse::from))
    }

    /// Start MUPdating one or more sleds, switches, or PSCs
    ///
    /// A target that already has update state (even from a successful MUPdate)
    /// is rejected until that state is cleared with `/clear-update-state` or a
    /// new repository is uploaded.
    #[endpoint {
        method = POST,
        path = "/update",
    }]
    async fn post_start_update(
        rqctx: RequestContext<Self::Context>,
        params: TypedBody<latest::update::StartUpdateParams>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError>;

    /// Clear MUPdate state for one or more sleds, switches, or PSCs
    ///
    /// Use this to reset update state after a completed or failed MUPdate. This
    /// fails with a 400 if any of the targets are currently being MUPdated.
    /// Otherwise, the response reports which targets had update state cleared
    /// and which had no update data to clear.
    #[endpoint {
        method = POST,
        path = "/clear-update-state",
    }]
    async fn post_clear_update_state(
        rqctx: RequestContext<Self::Context>,
        params: TypedBody<latest::update::ClearUpdateStateParams>,
    ) -> Result<
        HttpResponseOk<latest::update::ClearUpdateStateResponse>,
        HttpError,
    >;

    /// Abort running MUPdates for one or more sleds, switches, or PSCs
    ///
    /// Use this to abort a running MUPdate. This
    /// fails with a 400 if a target has no update state or if
    /// its update has already finished.
    /// Otherwise, every target's update is aborted.
    #[endpoint {
        method = POST,
        path = "/abort-update",
        versions = VERSION_ABORT_UPDATE..,
    }]
    async fn post_abort_update(
        rqctx: RequestContext<Self::Context>,
        params: TypedBody<latest::update::AbortUpdateParams>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError>;

    /// Query the current state of rack setup
    #[endpoint {
        method = GET,
        path = "/rack-setup",
    }]
    async fn get_rack_setup_state(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<HttpResponseOk<latest::rack_setup::RackSetupStatus>, HttpError>;

    /// Update (a subset of) the current RSS configuration
    ///
    /// Sensitive values (certificates, the recovery password hash, and BGP
    /// authentication keys) are not set through this endpoint.
    #[endpoint {
        method = PUT,
        path = "/rack-setup/config",
        versions = VERSION_MULTIRACK_JOIN..,
    }]
    async fn put_rss_config(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<latest::rack_setup::PutRssUserConfigInsensitive>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError>;

    #[endpoint {
        operation_id = "put_rss_config",
        method = PUT,
        path = "/rack-setup/config",
        versions = VERSION_BGP_PEER_SRC_ADDR..VERSION_MULTIRACK_JOIN,
    }]
    async fn put_rss_config_v3(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<v3::rack_setup::PutRssUserConfigInsensitive>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError> {
        let body =
            body.try_map(TryFrom::try_from).map_err(|e: anyhow::Error| {
                HttpError::for_bad_request(
                    None,
                    format!(
                        "Invalid conversion: {}",
                        InlineErrorChain::new(e.as_ref())
                    ),
                )
            })?;
        Self::put_rss_config(rqctx, body).await
    }

    #[endpoint {
        operation_id = "put_rss_config",
        method = PUT,
        path = "/rack-setup/config",
        versions = VERSION_FULL_SERVICE_IP_POOL_DETAILS..VERSION_BGP_PEER_SRC_ADDR,
    }]
    async fn put_rss_config_v2(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<v2::rack_setup::PutRssUserConfigInsensitive>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError> {
        Self::put_rss_config_v3(rqctx, body.map(Into::into)).await
    }

    #[endpoint {
        operation_id = "put_rss_config",
        method = PUT,
        path = "/rack-setup/config",
        versions = ..VERSION_FULL_SERVICE_IP_POOL_DETAILS,
    }]
    async fn put_rss_config_v1(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<v1::rack_setup::PutRssUserConfigInsensitive>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError> {
        Self::put_rss_config_v2(rqctx, body.map(Into::into)).await
    }

    /// Reset all RSS configuration to default values
    #[endpoint {
        method = DELETE,
        path = "/rack-setup/config",
    }]
    async fn delete_rss_config(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError>;

    /// Add an external certificate
    ///
    /// A certificate must be paired with its private key; the two may be posted
    /// in either order. Posting a certificate again before the pair completes
    /// replaces the pending certificate. Re-uploading a certificate and key that
    /// have already been accepted is detected as a duplicate: nothing is stored,
    /// and the response is `cert_key_duplicate_ignored`. If validation of a
    /// completed cert/key pair fails, both pending halves are discarded and must
    /// be re-posted.
    #[endpoint {
        method = POST,
        path = "/rack-setup/config/cert",
    }]
    async fn post_rss_config_cert(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<latest::rack_setup::CertificatePem>,
    ) -> Result<
        HttpResponseOk<latest::rack_setup::CertificateUploadResponse>,
        HttpError,
    >;

    /// Add the private key of an external certificate
    ///
    /// A private key must be paired with its certificate; the two may be posted
    /// in either order. Posting a key again before the pair completes replaces
    /// the pending key. Re-uploading a certificate and key that have already
    /// been accepted is detected as a duplicate: nothing is stored, and the
    /// response is `cert_key_duplicate_ignored`. If validation of a completed
    /// cert/key pair fails, both pending halves are discarded and must be
    /// re-posted.
    #[endpoint {
        method = POST,
        path = "/rack-setup/config/key",
    }]
    async fn post_rss_config_key(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<latest::rack_setup::PrivateKeyPem>,
    ) -> Result<
        HttpResponseOk<latest::rack_setup::CertificateUploadResponse>,
        HttpError,
    >;

    /// Set the BGP authentication key for a key ID
    ///
    /// A BGP peer in the RSS configuration may reference an authentication key
    /// by ID; the key material itself is set here, and rack setup is rejected
    /// until every referenced key ID has been set. Keys are write-only: this
    /// API never returns key material.
    ///
    /// Returns 400 if the key ID is not referenced by the current RSS
    /// configuration.
    #[endpoint {
        method = PUT,
        path = "/rack-setup/config/bgp-auth-key/{key_id}",
    }]
    async fn put_bgp_auth_key(
        rqctx: RequestContext<Self::Context>,
        path: Path<latest::rack_setup::BgpAuthKeyPath>,
        body: TypedBody<latest::rack_setup::BgpAuthKey>,
    ) -> Result<
        HttpResponseOk<latest::rack_setup::SetBgpAuthKeyStatus>,
        HttpError,
    >;

    /// Set the recovery-silo user password hash
    #[endpoint {
        method = PUT,
        path = "/rack-setup/config/recovery-user-password-hash",
    }]
    async fn put_rss_config_recovery_user_password_hash(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<latest::rack_setup::PutRecoveryUserPasswordHash>,
    ) -> Result<HttpResponseUpdatedNoContent, HttpError>;

    /// Run rack setup
    ///
    /// Returns an error if the rack setup configuration has not been fully
    /// populated.
    #[endpoint {
        method = POST,
        path = "/rack-setup",
    }]
    async fn post_run_rack_setup(
        rqctx: RequestContext<Self::Context>,
    ) -> Result<
        HttpResponseOk<latest::rack_setup::RunRackSetupResponse>,
        HttpError,
    >;

    /// Join this rack into an existing multirack cluster
    ///
    /// This is the multirack counterpart to running rack setup, and applies to
    /// every rack but the first: it initializes this rack's trust quorum,
    /// starts its sled-agents, and publishes its network configuration, but
    /// places no control plane services. Reconfigurator adopts the rack
    /// afterwards.
    ///
    /// Unlike rack setup, the configuration is not staged through this API
    /// beforehand; it is posted here in full and forwarded to the bootstrap
    /// agent. Progress is reported by `GET /rack-setup`, as a `RackOperation`
    /// whose `kind` is `multirack-join`.
    #[endpoint {
        method = POST,
        path = "/multirack-join",
        versions = VERSION_TRUST_QUORUM_MEMBERS..,
    }]
    async fn post_run_multirack_join(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<latest::rack_setup::MultirackJoinRequest>,
    ) -> Result<
        HttpResponseOk<latest::rack_setup::RunMultirackJoinResponse>,
        HttpError,
    >;

    /// Join this rack into an existing multirack cluster
    ///
    /// This is the multirack counterpart to running rack setup, and applies to
    /// every rack but the first: it initializes this rack's trust quorum,
    /// starts its sled-agents, and publishes its network configuration, but
    /// places no control plane services. Reconfigurator adopts the rack
    /// afterwards.
    ///
    /// Unlike rack setup, the configuration is not staged through this API
    /// beforehand; it is posted here in full and forwarded to the bootstrap
    /// agent. Progress is reported by `GET /rack-setup`, as a `RackOperation`
    /// whose `kind` is `multirack-join`.
    #[endpoint {
        operation_id = "post_run_multirack_join",
        method = POST,
        path = "/multirack-join",
        versions = VERSION_MULTIRACK_JOIN..VERSION_TRUST_QUORUM_MEMBERS,
    }]
    async fn post_run_multirack_join_v5(
        rqctx: RequestContext<Self::Context>,
        body: TypedBody<v5::rack_setup::MultirackJoinRequest>,
    ) -> Result<
        HttpResponseOk<v5::rack_setup::RunMultirackJoinResponse>,
        HttpError,
    > {
        Self::post_run_multirack_join(
            rqctx,
            body.try_map(TryFrom::try_from).map_err(|err| {
                HttpError::for_bad_request(
                    None,
                    InlineErrorChain::new(&err).to_string(),
                )
            })?,
        )
        .await
    }
}
