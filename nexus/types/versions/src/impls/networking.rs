// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::latest;
use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::external::SimpleIdentity;
use oxnet::IpNet;
use uuid::Uuid;

impl From<IpNet> for latest::networking::AddressLotBlockCreate {
    fn from(ipnet: IpNet) -> Self {
        match ipnet {
            IpNet::V4(v4) => Self {
                first_address: v4.first_addr().into(),
                last_address: v4.last_addr().into(),
            },
            IpNet::V6(v6) => Self {
                first_address: v6.first_addr().into(),
                last_address: v6.last_addr().into(),
            },
        }
    }
}

impl From<mg_api_types::bgp::session::FsmStateKind>
    for latest::networking::BgpPeerState
{
    fn from(s: mg_api_types::bgp::session::FsmStateKind) -> Self {
        use mg_api_types::bgp::session::FsmStateKind;
        match s {
            FsmStateKind::Idle => Self::Idle,
            FsmStateKind::Connect => Self::Connect,
            FsmStateKind::Active => Self::Active,
            FsmStateKind::OpenSent => Self::OpenSent,
            FsmStateKind::OpenConfirm => Self::OpenConfirm,
            FsmStateKind::ConnectionCollision => Self::ConnectionCollision,
            FsmStateKind::SessionSetup => Self::SessionSetup,
            FsmStateKind::Established => Self::Established,
        }
    }
}

impl latest::networking::BgpMessageHistory {
    pub fn new(arg: mg_admin_client::types::MessageHistory) -> Self {
        Self(arg)
    }
}

impl latest::networking::AggregateBgpMessageHistory {
    pub fn new(
        switch_histories: Vec<latest::networking::SwitchBgpHistory>,
    ) -> Self {
        Self { switch_histories }
    }
}

impl latest::networking::SwitchPortSettingsCreate {
    pub fn new(identity: IdentityMetadataCreateParams) -> Self {
        Self {
            identity,
            port_config: latest::networking::SwitchPortConfigCreate {
                geometry: latest::networking::SwitchPortGeometry::Qsfp28x1,
            },
            groups: Vec::new(),
            links: Vec::new(),
            interfaces: Vec::new(),
            routes: Vec::new(),
            bgp_peers: Vec::new(),
            addresses: Vec::new(),
        }
    }
}

impl SimpleIdentity for latest::networking::LldpNeighbor {
    fn id(&self) -> Uuid {
        self.id
    }
}

impl From<lldpd_types::system_info::ManagementAddress>
    for latest::networking::LldpManagementAddress
{
    fn from(value: lldpd_types::system_info::ManagementAddress) -> Self {
        Self {
            addr: value.addr.into(),
            interface_num: value.interface_num.into(),
            oid: value.oid.unwrap_or_default(),
        }
    }
}

impl From<lldpd_types::system_info::NetworkAddress>
    for latest::networking::LldpNetworkAddress
{
    fn from(value: lldpd_types::system_info::NetworkAddress) -> Self {
        match value {
            lldpd_types::system_info::NetworkAddress::IpAddr(ip) => {
                Self::IpAddr(ip)
            }
            lldpd_types::system_info::NetworkAddress::Ieee802(other) => {
                Self::Ieee802(other)
            }
        }
    }
}

impl From<lldp_protocol::types::InterfaceNum>
    for latest::networking::LldpInterfaceNum
{
    fn from(value: lldp_protocol::types::InterfaceNum) -> Self {
        match value {
            lldp_protocol::types::InterfaceNum::Unknown(unk) => {
                Self::Unknown(unk)
            }
            lldp_protocol::types::InterfaceNum::PortNumber(port) => {
                Self::PortNumber(port)
            }
            lldp_protocol::types::InterfaceNum::IfIndex(idx) => {
                Self::IfIndex(idx)
            }
        }
    }
}
