// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Rebooting a sled, which Nexus does by resetting the sled's SP through MGS.

use nexus_db_lookup::lookup;
use nexus_db_model::SledState;
use nexus_db_queries::authz;
use nexus_db_queries::context::OpContext;
use nexus_networking::GatewaySpResetError;
use nexus_networking::GatewaysByRack;
use nexus_networking::SpReading;
use nexus_types::deployment::PendingMgsUpdateDetails;
use nexus_types::external_api::sled::SledPolicy;
use nexus_types::identity::Asset;
use nexus_types::inventory::NotInInventory;
use nexus_types::inventory::PowerState;
use nexus_types::inventory::SpType;
use omicron_common::api::external::Error;
use sled_hardware_types::BaseboardId;
use slog::error;
use slog::info;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::net::SocketAddrV6;
use swrite::SWrite;
use swrite::swrite;

impl super::Nexus {
    /// Reboots a sled by resetting its SP through MGS.
    ///
    /// The sled's cubby comes from the latest inventory collection, which may
    /// be out of date. So the SP in that cubby is read again right before the
    /// reset, to avoid resetting a different sled that has since been put
    /// there.
    pub(crate) async fn sled_reboot(
        &self,
        opctx: &OpContext,
        sled_lookup: &lookup::Sled<'_>,
    ) -> Result<(), Error> {
        let (_authz_sled, sled) =
            sled_lookup.fetch_for(authz::Action::Modify).await?;
        let sled_id = sled.id();
        let log = &opctx.log.new(slog::o!("sled_id" => sled_id.to_string()));

        match sled.policy() {
            SledPolicy::InService { .. } => {}
            SledPolicy::Expunged => {
                return Err(Error::conflict(format!(
                    "cannot reboot sled {sled_id}: it has been expunged"
                )));
            }
        }
        match sled.state() {
            SledState::Active => {}
            SledState::Decommissioned => {
                return Err(Error::conflict(format!(
                    "cannot reboot sled {sled_id}: it has been decommissioned"
                )));
            }
        }

        let target = sled.baseboard_id();

        // A reboot during an MGS-managed update would interfere with the update
        // driver. In particular, resetting an SP that has a staged image
        // activates that image outside the driver's control.
        let blueprint = self.blueprint_current_loaded()?.blueprint;
        if let Some(update) = blueprint.pending_mgs_updates.get(&target) {
            let component = match &update.details {
                PendingMgsUpdateDetails::Sp(_) => "SP",
                PendingMgsUpdateDetails::Rot(_) => "RoT",
                PendingMgsUpdateDetails::RotBootloader(_) => "RoT bootloader",
                PendingMgsUpdateDetails::HostPhase1(_) => "host OS",
            };
            return Err(Error::conflict(format!(
                "cannot reboot sled {sled_id}: an update to its {component} is \
                 in progress; retry after the update finishes"
            )));
        }

        let Some(collection) = self.inventory_load_rx().borrow().clone() else {
            return Err(Error::unavail(&format!(
                "cannot locate sled {sled_id} to reboot it: no inventory \
                 collection exists yet; retry after the first collection"
            )));
        };
        let sp = collection.sp_for(&target).map_err(|NotInInventory(_)| {
            Error::unavail(&format!(
                "cannot locate sled {sled_id} to reboot it: the latest \
                 inventory collection does not include its SP; retry after \
                 the next collection"
            ))
        })?;
        match sp.sp_type {
            SpType::Sled => {}
            SpType::Switch | SpType::Power => {
                return Err(Error::internal_error(format!(
                    "sled {sled_id}'s baseboard {target} is a {:?} SP in \
                     inventory",
                    sp.sp_type,
                )));
            }
        }
        let rack_id = sled.rack_id();
        if sp.rack_id != rack_id {
            return Err(Error::unavail(&format!(
                "cannot locate sled {sled_id} to reboot it: the latest \
                 inventory collection places it in rack {}, not its own rack \
                 {rack_id}; retry after the next collection",
                sp.rack_id,
            )));
        }
        let slot = sp.sp_slot;
        let log = &log.new(slog::o!("slot" => slot));

        let gateways =
            GatewaysByRack::resolve_all_gateways(log, self.resolver())
                .await
                .map_err(|error| {
                    Error::unavail(&format!(
                        "cannot reboot sled {sled_id}: failed to find \
                         management gateways: {}",
                        InlineErrorChain::new(&*error),
                    ))
                })?;
        // MGS instances whose rack couldn't be determined are skipped, but
        // they're listed in the final error. If the target is a scrimlet, a
        // skipped MGS may be the only one that could have sent the reset,
        // because the scrimlet's own MGS refuses to.
        let mut failures = Vec::new();
        for unknown in gateways.unknown() {
            let error = InlineErrorChain::new(&unknown.error).to_string();
            warn!(
                log,
                "could not determine the rack of an MGS, skipping it";
                "mgs_addr" => %unknown.client.addr,
                "error" => &error,
            );
            failures.push((unknown.client.addr, error));
        }
        let Some(gateways) = gateways.for_rack(&rack_id) else {
            return Err(Error::unavail(&format!(
                "cannot reboot sled {sled_id}: no management gateways found \
                 for rack {rack_id} ({})",
                mgs_failure_list(&failures),
            )));
        };

        // This loop doesn't use mgs-updates' `try_all_serially`, because that
        // also moves on to the next MGS after a communication error. By then
        // the reset may have reached the SP, and a second reset could reboot
        // the sled twice. Here, we only move on if the SP couldn't be read (in
        // which case nothing has been sent yet), or if MGS definitely refused
        // to send the reset.
        for mgs in gateways {
            let reading = match mgs.read_sp(SpType::Sled, slot).await {
                Ok(reading) => reading,
                Err(error) => {
                    let error = InlineErrorChain::new(&error).to_string();
                    warn!(
                        log,
                        "failed to read the sled's SP through MGS";
                        "mgs_addr" => %mgs.addr,
                        "error" => &error,
                    );
                    failures.push((mgs.addr, error));
                    continue;
                }
            };
            match SledRebootDecision::for_reading(&target, reading) {
                SledRebootDecision::SendReset => {}
                SledRebootDecision::NotPoweredOn { power_state } => {
                    return Err(Error::conflict(format!(
                        "cannot reboot sled {sled_id}: it is powered off \
                         (power state {power_state:?}), and resetting its SP \
                         would power it on"
                    )));
                }
                SledRebootDecision::OtherBaseboardPresent { found } => {
                    return Err(Error::unavail(&format!(
                        "cannot reboot sled {sled_id}: the latest inventory \
                         collection places it in cubby {slot}, but the \
                         management gateway at {} found {found} there; retry \
                         after the next collection",
                        mgs.addr,
                    )));
                }
            }

            match mgs.sp_reset(SpType::Sled, slot).await {
                Ok(()) => {
                    info!(
                        log,
                        "reset the sled's SP to reboot it";
                        "mgs_addr" => %mgs.addr,
                    );
                    return Ok(());
                }
                Err(error @ GatewaySpResetError::Refused(_)) => {
                    // MGS refuses to reset the SP of the sled it runs on, which
                    // happens when the target is a scrimlet. The reset was not
                    // sent, so the MGS on the other scrimlet can send it.
                    let error = InlineErrorChain::new(&error).to_string();
                    info!(
                        log,
                        "MGS refused to reset the sled's SP, trying the next \
                         MGS";
                        "mgs_addr" => %mgs.addr,
                        "error" => &error,
                    );
                    failures.push((mgs.addr, error));
                }
                Err(error @ GatewaySpResetError::MayHaveReset(_)) => {
                    // The reset may or may not have reached the SP, so we don't
                    // send it again through another MGS. A second reset could
                    // reboot the sled twice.
                    let error = InlineErrorChain::new(&error).to_string();
                    error!(
                        log,
                        "failed to reset the sled's SP; it may or may not be \
                         rebooting";
                        "mgs_addr" => %mgs.addr,
                        "error" => &error,
                    );
                    return Err(Error::unavail(&format!(
                        "failed to reset sled {sled_id}'s SP through the \
                         management gateway at {}, so the sled may or may not \
                         be rebooting: {error}",
                        mgs.addr,
                    )));
                }
            }
        }

        let failures = mgs_failure_list(&failures);
        warn!(
            log,
            "no MGS could reset the sled's SP";
            "failures" => &failures,
        );
        Err(Error::unavail(&format!(
            "cannot reboot sled {sled_id}: no management gateway could reset \
             its SP in cubby {slot} ({failures})",
        )))
    }
}

// TODO-RAINCLAUDE: Formats the MGS instances that couldn't be used, and why,
// as one line for an error message.
fn mgs_failure_list(failures: &[(SocketAddrV6, String)]) -> String {
    let mut list = String::new();
    for (addr, error) in failures {
        let separator = if list.is_empty() { "" } else { "; " };
        swrite!(list, "{separator}{addr}: {error}");
    }
    list
}

/// What to do with a sled, based on a reading of its cubby's SP taken right
/// before a reboot.
#[derive(Debug, PartialEq, Eq)]
enum SledRebootDecision {
    /// The target sled is in the cubby and powered on, so reset its SP.
    SendReset,
    /// The target sled is in the cubby, but it isn't in A0.
    ///
    /// The reboot is refused, because resetting the SP would power the sled on.
    /// (When the SP boots, its sequencer brings the host up to A0.)
    NotPoweredOn { power_state: PowerState },
    /// A different sled is in the cubby, which means inventory is out of date.
    ///
    /// The reboot is refused, because resetting this SP would reboot the wrong
    /// sled.
    OtherBaseboardPresent { found: BaseboardId },
}

impl SledRebootDecision {
    fn for_reading(target: &BaseboardId, reading: SpReading) -> Self {
        if reading.baseboard_id != *target {
            return SledRebootDecision::OtherBaseboardPresent {
                found: reading.baseboard_id,
            };
        }
        match reading.power_state {
            PowerState::A0 => SledRebootDecision::SendReset,
            power_state @ (PowerState::A1 | PowerState::A2) => {
                SledRebootDecision::NotPoweredOn { power_state }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sled_reboot_decision() {
        let target = BaseboardId {
            part_number: "913-0000019".to_owned(),
            serial_number: "BRM42220001".to_owned(),
        };
        let other = BaseboardId {
            part_number: "913-0000019".to_owned(),
            serial_number: "BRM42220002".to_owned(),
        };

        // A different baseboard in the cubby takes priority over every power
        // state, because the power state that was read belongs to some other
        // sled.
        let cases = [
            (
                "target in A0",
                &target,
                PowerState::A0,
                SledRebootDecision::SendReset,
            ),
            (
                "target in A1",
                &target,
                PowerState::A1,
                SledRebootDecision::NotPoweredOn {
                    power_state: PowerState::A1,
                },
            ),
            (
                "target in A2",
                &target,
                PowerState::A2,
                SledRebootDecision::NotPoweredOn {
                    power_state: PowerState::A2,
                },
            ),
            (
                "other sled in A0",
                &other,
                PowerState::A0,
                SledRebootDecision::OtherBaseboardPresent {
                    found: other.clone(),
                },
            ),
            (
                "other sled in A1",
                &other,
                PowerState::A1,
                SledRebootDecision::OtherBaseboardPresent {
                    found: other.clone(),
                },
            ),
            (
                "other sled in A2",
                &other,
                PowerState::A2,
                SledRebootDecision::OtherBaseboardPresent {
                    found: other.clone(),
                },
            ),
        ];
        for (description, found, power_state, expected) in cases {
            let reading =
                SpReading { baseboard_id: found.clone(), power_state };
            assert_eq!(
                SledRebootDecision::for_reading(&target, reading),
                expected,
                "{description}",
            );
        }
    }
}
