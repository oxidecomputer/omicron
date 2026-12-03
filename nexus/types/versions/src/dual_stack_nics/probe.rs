// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Probe types for version DUAL_STACK_NICS.

use omicron_common::api::external::Name;
use omicron_uuid_kinds::SledUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sled_agent_types_versions::v10::inventory::NetworkInterface;
use uuid::Uuid;

use crate::Unrepresentable;
use crate::v2025_11_20_00::probe::ProbeExternalIp;

#[derive(Debug, Clone, JsonSchema, Serialize, Deserialize)]
pub struct ProbeInfo {
    pub id: Uuid,
    pub name: Name,
    #[schemars(with = "Uuid")]
    pub sled: SledUuid,
    pub external_ips: Vec<ProbeExternalIp>,
    pub interface: NetworkInterface,
}

impl TryFrom<ProbeInfo> for crate::v2025_11_20_00::probe::ProbeInfo {
    type Error = Unrepresentable;

    fn try_from(
        new: ProbeInfo,
    ) -> Result<crate::v2025_11_20_00::probe::ProbeInfo, Self::Error> {
        let interface =
            new.interface.try_into().map_err(|_| Unrepresentable {
                what: "a network interface with both IPv4 and IPv6 addresses",
            })?;
        Ok(crate::v2025_11_20_00::probe::ProbeInfo {
            id: new.id,
            name: new.name,
            sled: new.sled,
            external_ips: new.external_ips,
            interface,
        })
    }
}
