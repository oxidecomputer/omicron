// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! MGS operations for powering off a sled.

use crate::GatewayClient;
use gateway_client::types::IgnitionCommand;
use gateway_types::component::PowerState;
use gateway_types::component::SpType;
use nexus_types::sled_expunge::CubbyUnidentified;
use nexus_types::sled_expunge::MgsPowerOffFailure;
use sled_hardware_types::BaseboardId;
use slog::Logger;
use slog::info;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::net::SocketAddrV6;

type MgsClientError = gateway_client::Error<gateway_client::types::Error>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SledCubbyReading {
    pub baseboard_id: BaseboardId,
    pub power_state: PowerState,
}

impl SledCubbyReading {
    pub async fn read(
        log: &Logger,
        mgs: &GatewayClient,
        slot: u16,
    ) -> Result<Self, CubbyUnidentified> {
        let state = match mgs.client.sp_get(&SpType::Sled, slot).await {
            Ok(response) => response.into_inner(),
            Err(error) => {
                return Err(classify_sp_get_error(log, mgs.addr, slot, &error));
            }
        };
        let baseboard_id = BaseboardId {
            part_number: state.model,
            serial_number: state.serial_number,
        };
        Ok(Self { baseboard_id, power_state: state.power_state })
    }
}

fn classify_sp_get_error(
    log: &Logger,
    mgs_addr: SocketAddrV6,
    slot: u16,
    error: &MgsClientError,
) -> CubbyUnidentified {
    let message = InlineErrorChain::new(error).to_string();
    match error {
        MgsClientError::ErrorResponse(response)
            if response.error_code.as_deref()
                == Some("SpCommunicationFailed") =>
        {
            // This is the only error we classify as `SpUnreachable`.
            info!(
                log,
                "MGS could not reach the SP in a sled cubby";
                "mgs_addr" => %mgs_addr,
                "slot" => slot,
                "error" => &message,
            );
            CubbyUnidentified::SpUnreachable { error: message }
        }
        // All other errors are classified as `MgsRequestFailed`.
        MgsClientError::ErrorResponse(_)
        | MgsClientError::InvalidRequest(_)
        | MgsClientError::CommunicationError(_)
        | MgsClientError::InvalidUpgrade(_)
        | MgsClientError::ResponseBodyError(_)
        | MgsClientError::InvalidResponsePayload(_, _)
        | MgsClientError::UnexpectedResponse(_)
        | MgsClientError::Custom(_) => {
            warn!(
                log,
                "reading a sled cubby's SP state through MGS failed";
                "mgs_addr" => %mgs_addr,
                "slot" => slot,
                "error" => &message,
            );
            CubbyUnidentified::MgsRequestFailed { error: message }
        }
    }
}

/// Sends an ignition power-off to one sled cubby through one
///
/// On success, the cubby's power is already cut.
pub async fn ignition_power_off_sled_cubby(
    log: &Logger,
    mgs: &GatewayClient,
    slot: u16,
) -> Result<(), MgsPowerOffFailure> {
    match mgs
        .client
        .ignition_command(&SpType::Sled, slot, IgnitionCommand::PowerOff)
        .await
    {
        Ok(_) => {
            info!(
                log,
                "powered off sled through ignition";
                "mgs_addr" => %mgs.addr,
                "slot" => slot,
            );
            Ok(())
        }
        Err(error) => {
            let error = InlineErrorChain::new(&error).to_string();
            warn!(
                log,
                "failed to power off sled through ignition";
                "mgs_addr" => %mgs.addr,
                "slot" => slot,
                "error" => &error,
            );
            Err(MgsPowerOffFailure::IgnitionPowerOffFailed { error })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gateway_client::ResponseValue;
    use omicron_test_utils::dev::test_setup_log;
    use reqwest::StatusCode;
    use reqwest::header::HeaderMap;
    use std::net::Ipv6Addr;

    // --- MGS errors ---

    #[test]
    fn test_classify_sp_get_error() {
        let logctx = test_setup_log("test_classify_sp_get_error");
        let log = &logctx.log;
        let mgs_addr = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 12225, 0, 0);
        let response = |error_code: Option<&str>| {
            MgsClientError::ErrorResponse(ResponseValue::new(
                gateway_client::types::Error {
                    error_code: error_code.map(str::to_string),
                    message: String::new(),
                    request_id: String::new(),
                },
                StatusCode::SERVICE_UNAVAILABLE,
                HeaderMap::new(),
            ))
        };
        let sp_unreachable = response(Some("SpCommunicationFailed"));
        assert_eq!(
            classify_sp_get_error(log, mgs_addr, 0, &sp_unreachable),
            CubbyUnidentified::SpUnreachable {
                error: InlineErrorChain::new(&sp_unreachable).to_string(),
            },
        );
        let mgs_request_failed = [
            response(Some("DiscoveryNotYetComplete")),
            response(Some("Timeout")),
            response(None),
            MgsClientError::InvalidRequest(String::new()),
        ];
        for error in mgs_request_failed {
            assert_eq!(
                classify_sp_get_error(log, mgs_addr, 0, &error),
                CubbyUnidentified::MgsRequestFailed {
                    error: InlineErrorChain::new(&error).to_string(),
                },
                "{error}",
            );
        }
        logctx.cleanup_successful();
    }
}
