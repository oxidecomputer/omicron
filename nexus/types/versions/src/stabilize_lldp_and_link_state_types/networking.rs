// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use std::net::IpAddr;

use chrono::DateTime;
use chrono::Utc;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// Information about LLDP advertisements from other network entities directly
/// connected to a switch port. This structure contains both metadata about
/// when and where the neighbor was seen, as well as the specific information
/// the neighbor was advertising.
#[derive(Clone, Debug, Deserialize, JsonSchema, Serialize, PartialEq)]
pub struct LldpNeighbor {
    // Unique ID assigned to this neighbor - only used for pagination
    #[serde(skip)]
    pub id: Uuid,

    /// The port on which the neighbor was seen
    pub local_port: String,

    /// Initial sighting of this LldpNeighbor
    pub first_seen: DateTime<Utc>,

    /// Most recent sighting of this LldpNeighbor
    pub last_seen: DateTime<Utc>,

    /// The LLDP link name advertised by the neighbor
    pub link_name: String,

    /// The LLDP link description advertised by the neighbor
    pub link_description: Option<String>,

    /// The LLDP chassis identifier advertised by the neighbor
    pub chassis_id: String,

    /// The LLDP system name advertised by the neighbor
    pub system_name: Option<String>,

    /// The LLDP system description advertised by the neighbor
    pub system_description: Option<String>,

    /// The LLDP management address(es) advertised by the neighbor
    pub management_addrs: Vec<LldpManagementAddress>,
}

/// Identifies the address and port/interface by which an LLDP peer
/// may be reached.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
pub struct LldpManagementAddress {
    pub addr: LldpNetworkAddress,
    pub interface_num: LldpInterfaceNum,
    pub oid: Vec<u8>,
}

/// The address by which an LLDP neighbor may be reached.
#[derive(
    Clone,
    Debug,
    Hash,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Deserialize,
    JsonSchema,
    Serialize,
)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum LldpNetworkAddress {
    IpAddr(IpAddr),

    /// Includes all 802 media plus Ethernet "canonical format".
    Ieee802(Vec<u8>),
}

/// The port or interface through which an LLDP neighbor's
/// address may be reached.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum LldpInterfaceNum {
    Unknown(u32),
    IfIndex(u32),
    PortNumber(u32),
}

impl From<LldpNeighbor> for crate::v2025_11_20_00::networking::LldpNeighbor {
    fn from(value: LldpNeighbor) -> Self {
        Self {
            id: value.id,
            local_port: value.local_port,
            first_seen: value.first_seen,
            last_seen: value.last_seen,
            link_name: value.link_name,
            link_description: value.link_description,
            chassis_id: value.chassis_id,
            system_name: value.system_name,
            system_description: value.system_description,
            management_ip: value
                .management_addrs
                .into_iter()
                .map(Into::into)
                .collect(),
        }
    }
}

impl From<LldpManagementAddress> for lldp_protocol::types::ManagementAddress {
    fn from(value: LldpManagementAddress) -> Self {
        Self {
            addr: value.addr.into(),
            interface_num: value.interface_num.into(),
            oid: (!value.oid.is_empty()).then_some(value.oid),
        }
    }
}

impl From<LldpNetworkAddress> for lldp_protocol::types::NetworkAddress {
    fn from(value: LldpNetworkAddress) -> Self {
        match value {
            LldpNetworkAddress::IpAddr(ip) => Self::IpAddr(ip),
            LldpNetworkAddress::Ieee802(other) => Self::IEEE802(other),
        }
    }
}

impl From<LldpInterfaceNum> for lldp_protocol::types::InterfaceNum {
    fn from(value: LldpInterfaceNum) -> Self {
        match value {
            LldpInterfaceNum::Unknown(unk) => Self::Unknown(unk),
            LldpInterfaceNum::IfIndex(idx) => Self::IfIndex(idx),
            LldpInterfaceNum::PortNumber(port) => Self::PortNumber(port),
        }
    }
}
