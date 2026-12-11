// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_common::api::external::IpVersion;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

use crate::v2025_11_20_00::ip_pool::IpPoolType;
use crate::v2026_06_11_00;
use crate::v2026_06_11_00::ip_pool::IpPoolAssignment;

/// Create-time parameters for an `IpPool`.
///
/// For multicast pools, all ranges must be either Any-Source Multicast (ASM)
/// or Source-Specific Multicast (SSM), but not both. Mixing ASM and SSM
/// ranges in the same pool is not allowed.
///
/// ASM: IPv4 outside `232.0.0.0/8`, IPv6 other than SSM.
///
/// SSM: IPv4 `232.0.0.0/8`, IPv6 `ff3x` or `ffbx` with a zero prefix-length
/// octet.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct IpPoolCreate {
    #[serde(flatten)]
    pub identity: IdentityMetadataCreateParams,
    /// The IP version of the pool.
    ///
    /// The default is IPv4.
    #[serde(default = "IpVersion::v4")]
    pub ip_version: IpVersion,
    /// Type of IP pool (defaults to Unicast)
    #[serde(default)]
    pub pool_type: IpPoolType,
    /// What this pool is assigned to (defaults to Silos).
    #[serde(default = "default_assignment")]
    pub assignment: IpPoolAssignment,
}

const fn default_assignment() -> IpPoolAssignment {
    IpPoolAssignment::Silos
}

impl From<v2026_06_11_00::ip_pool::IpPoolCreate> for IpPoolCreate {
    fn from(old: v2026_06_11_00::ip_pool::IpPoolCreate) -> Self {
        Self {
            identity: old.identity,
            ip_version: old.ip_version,
            pool_type: old.pool_type,
            assignment: old.assignment,
        }
    }
}
