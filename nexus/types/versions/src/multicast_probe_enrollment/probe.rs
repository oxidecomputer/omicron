// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Probe types for version `MULTICAST_PROBE_ENROLLMENT`.

use omicron_common::api::external::IdentityMetadataCreateParams;
use omicron_uuid_kinds::SledUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::v2026_01_05_00;
use crate::v2026_01_05_00::ip_pool::PoolSelector;
use crate::v2026_01_08_00::multicast::MulticastGroupJoinSpec;

/// Create time parameters for probes.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct ProbeCreate {
    #[serde(flatten)]
    pub identity: IdentityMetadataCreateParams,
    #[schemars(with = "Uuid")]
    pub sled: SledUuid,
    /// Pool to allocate from.
    #[serde(default)]
    pub pool_selector: PoolSelector,
    /// Multicast groups this probe should join at creation.
    ///
    /// Groups can be specified by name, UUID, or IP address. A group selected
    /// by name or IP address is created only if it does not exist, while a
    /// group selected by UUID must already exist.
    ///
    /// Creating a group by name allocates its address from a multicast pool
    /// linked to the silo. Nexus uses ASM pools for groups without sources.
    /// If sources are specified, Nexus will attempt SSM pools first (even if
    /// the silo's default pool is ASM), and then ASM pools.
    ///
    /// When the linked pools include both IPv4 and IPv6, `ip_version` selects
    /// between them. It only applies when Nexus creates a group by name. An
    /// existing group, or one that's selected by UUID or IP address, resolves
    /// without it.
    ///
    /// Creating a group by IP address requires a linked multicast pool
    /// that contains this address.
    ///
    /// Memberships are fixed at creation time. Recreate the probe to modify
    /// them.
    #[serde(default)]
    pub multicast_groups: Vec<MulticastGroupJoinSpec>,
}

impl From<v2026_01_05_00::probe::ProbeCreate> for ProbeCreate {
    fn from(old: v2026_01_05_00::probe::ProbeCreate) -> ProbeCreate {
        ProbeCreate {
            identity: old.identity,
            sled: old.sled,
            pool_selector: old.pool_selector,
            multicast_groups: Vec::new(),
        }
    }
}
