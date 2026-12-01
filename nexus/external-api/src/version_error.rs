// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Errors for requests with an incompatible API version, and the external
//! API's version policy

use crate::SYSTEM_RELEASE_NUMBER;
use crate::latest_version;
use crate::oldest_version;
use dropshot::Body;
use dropshot::ClientErrorStatusCode;
use dropshot::ClientSpecifiesVersionInHeader;
use dropshot::DynamicVersionPolicy;
use dropshot::HttpError;
use dropshot::RequestContext;
use dropshot::ServerContext;
use dropshot::semver::Version;
use nexus_types_versions::Unrepresentable;
use omicron_common::api::VERSION_HEADER;

/// Reason a request cannot be served at its API version
#[derive(Debug)]
pub(crate) enum VersionProblem {
    /// The response has something the request's API version cannot express.
    Unrepresentable {
        // The None can't really happen in practice because this only gets
        // constructed after Dropshot has parsed the version header, but the
        // types don't know that.
        requested: Option<Version>,
        what: &'static str,
    },
    /// The request asks for a version newer than the server has.
    TooNew(Version),
    /// The request asks for a version older than the oldest the server serves.
    Retired(Version),
}

/// Build an `ApiVersionMismatch` error
pub(crate) fn version_error(problem: VersionProblem) -> HttpError {
    // A version the server doesn't serve is a bad request. An unrepresentable
    // response comes from a valid request, so it gets 406 instead.
    let (status, problem) = match problem {
        VersionProblem::Unrepresentable { requested, what } => {
            let requested =
                requested.map(|v| format!(", {v},")).unwrap_or_default();
            (
                ClientErrorStatusCode::NOT_ACCEPTABLE,
                format!(
                    "Your client's API version{requested} is too old for this \
                     response, which includes {what}."
                ),
            )
        }
        VersionProblem::TooNew(requested) => (
            ClientErrorStatusCode::BAD_REQUEST,
            format!(
                "Your client's API version, {requested}, is too new for this \
                 system."
            ),
        ),
        VersionProblem::Retired(requested) => (
            ClientErrorStatusCode::BAD_REQUEST,
            format!(
                "Your client's API version, {requested}, is no longer \
                 supported."
            ),
        ),
    };
    let latest = latest_version();
    HttpError::for_client_error(
        Some(String::from("ApiVersionMismatch")),
        status,
        format!(
            "{problem} Use a client for system version \
             {SYSTEM_RELEASE_NUMBER}, generated from API version {latest}. If \
             you set the `api-version` header yourself, send {latest}."
        ),
    )
}

/// The version in the request's `api-version` header. At this point, Dropshot
/// has already parsed it and checked it against the versions this server
/// serves. A request without the header is served at the latest version, so a
/// handler for an older version always gets `Some`.
pub(crate) fn requested_version<C: ServerContext>(
    rqctx: &RequestContext<C>,
) -> Option<Version> {
    let value = rqctx.request.headers().get(VERSION_HEADER)?;
    value.to_str().ok()?.parse().ok()
}

/// Convert a response to an older API version, or explain why it can't be.
/// `requested` is the result of [`requested_version`].
pub(crate) fn to_older<T, U>(
    requested: &Option<Version>,
    value: T,
) -> Result<U, HttpError>
where
    U: TryFrom<T, Error = Unrepresentable>,
{
    U::try_from(value).map_err(|e| {
        version_error(VersionProblem::Unrepresentable {
            requested: requested.clone(),
            what: e.what,
        })
    })
}

/// The external API's version policy. It is Dropshot's
/// `ClientSpecifiesVersionInHeader`, except that it rejects versions the server
/// doesn't serve with `version_error`'s messages.
#[derive(Debug)]
pub struct ExternalVersionPolicy;

impl DynamicVersionPolicy for ExternalVersionPolicy {
    fn request_extract_version(
        &self,
        request: &http::Request<Body>,
        log: &slog::Logger,
    ) -> Result<Version, HttpError> {
        // `ClientSpecifiesVersionInHeader` returns a 400 if the header is not
        // ASCII or does not parse as semver, which we want. It also rejects
        // versions above the maximum passed to `new` (or below a minimum,
        // if set). We skip that check by passing `largest` as the max and
        // no minimum. Then we check the range against the actual max and min
        // version so we can return our nicer errors.
        //
        // There is one pathological case where `ClientSpecifiesVersionInHeader`
        // will still fail due to the version being out of range despite our
        // passing the largest possible max, namely if the user passes a version
        // with `u64::MAX` for all three numbers plus build metadata. Handling
        // that seems unnecessary.
        let largest = Version::new(u64::MAX, u64::MAX, u64::MAX);
        let version =
            ClientSpecifiesVersionInHeader::new(VERSION_HEADER, largest)
                // Since we don't have control over all clients to the external
                // API, we allow the api-version header to not be specified
                // (picking the latest version in that case). However, all
                // clients that *are* under our control should specify the
                // api-version header.
                .on_missing(latest_version())
                .request_extract_version(request, log)?;
        if version > latest_version() {
            Err(version_error(VersionProblem::TooNew(version)))
        } else if version < oldest_version() {
            // Reject requests for versions older than the oldest one that this
            // server still supports.
            Err(version_error(VersionProblem::Retired(version)))
        } else {
            Ok(version)
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_version_error_message() {
        let requested = Version::new(1, 2, 3);
        let latest = latest_version();
        let guidance = format!(
            "Use a client for system version {SYSTEM_RELEASE_NUMBER}, \
             generated from API version {latest}. If you set the \
             `api-version` header yourself, send {latest}."
        );
        let cases = [
            (
                VersionProblem::Unrepresentable {
                    requested: Some(requested.clone()),
                    what: "a frobnicated widget",
                },
                406,
                format!(
                    "Your client's API version, 1.2.3, is too old for this \
                     response, which includes a frobnicated widget. {guidance}"
                ),
            ),
            (
                VersionProblem::Unrepresentable {
                    requested: None,
                    what: "a frobnicated widget",
                },
                406,
                format!(
                    "Your client's API version is too old for this response, \
                     which includes a frobnicated widget. {guidance}"
                ),
            ),
            (
                VersionProblem::TooNew(requested.clone()),
                400,
                format!(
                    "Your client's API version, 1.2.3, is too new for this \
                     system. {guidance}"
                ),
            ),
            (
                VersionProblem::Retired(requested),
                400,
                format!(
                    "Your client's API version, 1.2.3, is no longer \
                     supported. {guidance}"
                ),
            ),
        ];
        for (problem, status, message) in cases {
            let error = version_error(problem);
            assert_eq!(error.status_code.as_u16(), status);
            assert_eq!(error.error_code.as_deref(), Some("ApiVersionMismatch"));
            assert_eq!(error.external_message, message);
        }
    }

    fn extract(header: Option<&[u8]>) -> Result<Version, HttpError> {
        let mut request = http::Request::builder();
        if let Some(header) = header {
            request = request.header(VERSION_HEADER, header);
        }
        let request = request.body(Body::empty()).unwrap();
        let log = slog::Logger::root(slog::Discard, slog::o!());
        ExternalVersionPolicy.request_extract_version(&request, &log)
    }

    #[test]
    fn test_policy() {
        let latest = latest_version();
        let oldest = oldest_version();

        assert_eq!(extract(None).unwrap(), latest);
        for version in [&oldest, &latest] {
            assert_eq!(
                extract(Some(version.to_string().as_bytes())).unwrap(),
                *version
            );
        }

        // Rejected versions get the errors tested above.
        let too_new = Version::new(latest.major + 1, 0, 0);
        let error = extract(Some(too_new.to_string().as_bytes())).unwrap_err();
        assert_eq!(
            error.external_message,
            version_error(VersionProblem::TooNew(too_new)).external_message
        );
        let too_old = Version::new(oldest.major - 1, 0, 0);
        let error = extract(Some(too_old.to_string().as_bytes())).unwrap_err();
        assert_eq!(
            error.external_message,
            version_error(VersionProblem::Retired(too_old)).external_message
        );

        // A header that isn't a version is a plain 400 from Dropshot.
        let error = extract(Some(b"latest")).unwrap_err();
        assert_eq!(error.status_code.as_u16(), 400);
        assert_eq!(error.error_code, None);
    }
}
