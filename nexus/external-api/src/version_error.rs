// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Errors for requests with an incompatible API version

use crate::SYSTEM_RELEASE_NUMBER;
use crate::latest_version;
use dropshot::ClientErrorStatusCode;
use dropshot::HttpError;
use nexus_types_versions::Unrepresentable;

/// Build a 406 `ApiVersionMismatch` error
pub(crate) fn version_error(
    Unrepresentable { what }: Unrepresentable,
) -> HttpError {
    let latest = latest_version();
    HttpError::for_client_error(
        Some(String::from("ApiVersionMismatch")),
        ClientErrorStatusCode::NOT_ACCEPTABLE,
        format!(
            "Your client's API version is too old for this response, which \
             includes {what}. Use a client for system version \
             {SYSTEM_RELEASE_NUMBER}, generated from API version {latest}. If \
             you set the `api-version` header yourself, send {latest}."
        ),
    )
}

/// Convert a response to an older API version, or explain why it can't be.
pub(crate) fn to_older<T, U>(value: T) -> Result<U, HttpError>
where
    U: TryFrom<T, Error = Unrepresentable>,
{
    U::try_from(value).map_err(version_error)
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_version_error_message() {
        let error =
            version_error(Unrepresentable { what: "a frobnicated widget" });
        let latest = latest_version();
        assert_eq!(error.status_code.as_u16(), 406);
        assert_eq!(error.error_code.as_deref(), Some("ApiVersionMismatch"));
        assert_eq!(
            error.external_message,
            format!(
                "Your client's API version is too old for this response, \
                 which includes a frobnicated widget. Use a client for system \
                 version {SYSTEM_RELEASE_NUMBER}, generated from API version \
                 {latest}. If you set the `api-version` header yourself, send \
                 {latest}."
            ),
        );
    }
}
