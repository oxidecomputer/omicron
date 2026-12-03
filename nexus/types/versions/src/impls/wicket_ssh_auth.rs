// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Functional code for wicket SSH authentication types.

use crate::latest::wicket_ssh_auth::WicketSshAuth;
use crate::latest::wicket_ssh_auth::WicketSshAuthKeysCreate;
use crate::latest::wicket_ssh_auth::WicketSshAuthKind;
use crate::latest::wicket_ssh_auth::WicketSshAuthKindCreate;
use crate::latest::wicket_ssh_auth::WicketSshAuthStatusSledLatest;
use crate::latest::wicket_ssh_auth::WicketSshAuthSwitchZoneStatus;
use crate::latest::wicket_ssh_auth::WicketSshKey;
use crate::latest::wicket_ssh_auth::WicketSshKeyCreate;
use omicron_generation_kinds::WicketSshAuthGeneration;
use sled_agent_types_versions::latest::inventory as sled_agent_types;

impl WicketSshAuthKeysCreate {
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    pub fn into_keys(self) -> impl Iterator<Item = WicketSshKeyCreate> {
        self.0.into_iter()
    }
}

impl From<WicketSshAuth> for sled_agent_types::WicketSshAuth {
    fn from(value: WicketSshAuth) -> Self {
        let WicketSshAuth {
            // meaningful fields to sled-agent
            generation,
            kind,
            // fields only meaningful to nexus
            time_created: _,
            description: _,
        } = value;

        Self { generation, kind: kind.into() }
    }
}

impl From<WicketSshAuthKind> for sled_agent_types::WicketSshAuthKind {
    fn from(value: WicketSshAuthKind) -> Self {
        match value {
            WicketSshAuthKind::Unauthenticated => Self::Unauthenticated,
            WicketSshAuthKind::PublicKeys {
                authorized_keys,
                allow_support_keys,
            } => Self::PublicKeys {
                authorized_keys: authorized_keys
                    .into_iter()
                    .map(|ak| {
                        let WicketSshKey { key, description: _ } = ak;
                        key
                    })
                    .collect(),
                allow_support_keys,
            },
        }
    }
}

impl From<WicketSshAuthKindCreate> for WicketSshAuthKind {
    fn from(value: WicketSshAuthKindCreate) -> Self {
        match value {
            WicketSshAuthKindCreate::Unauthenticated => Self::Unauthenticated,
            WicketSshAuthKindCreate::PublicKeys {
                authorized_keys,
                allow_support_keys,
            } => Self::PublicKeys {
                authorized_keys: authorized_keys
                    .into_keys()
                    .map(|ak| WicketSshKey {
                        key: ak.key.into_string(),
                        description: ak.description,
                    })
                    .collect(),
                allow_support_keys,
            },
        }
    }
}

impl From<sled_agent_types::WicketSshAuthStatus>
    for WicketSshAuthSwitchZoneStatus
{
    fn from(value: sled_agent_types::WicketSshAuthStatus) -> Self {
        match value {
            sled_agent_types::WicketSshAuthStatus::NoSwitchZone => {
                Self::NoSwitchZone
            }
            sled_agent_types::WicketSshAuthStatus::SwitchZone {
                effective_auth_gen,
                last_error,
            } => Self::SwitchZone {
                effective_generation: effective_auth_gen,
                last_error,
            },
        }
    }
}

impl WicketSshAuthStatusSledLatest {
    /// Get the effective generation reported by this sled
    ///
    /// For sleds with a switch zone, this is the generation in effect in the
    /// switch zone. For sleds without a switch zone, this is their persisted
    /// generation.
    ///
    /// Returns `None` if this status is "unknown" (e.g., the sled wasn't
    /// present in inventory because it's powered off) or if the sled doesn't
    /// yet have a persisted generation (e.g., if it's recently been added to
    /// the control plane and hasn't been set up yet).
    pub fn effective_generation(&self) -> Option<WicketSshAuthGeneration> {
        match self {
            WicketSshAuthStatusSledLatest::Unknown => None,
            WicketSshAuthStatusSledLatest::Known {
                persisted_generation,
                switch_zone_status,
            } => match switch_zone_status {
                WicketSshAuthSwitchZoneStatus::NoSwitchZone => {
                    *persisted_generation
                }
                WicketSshAuthSwitchZoneStatus::SwitchZone {
                    effective_generation,
                    last_error: _,
                } => Some(*effective_generation),
            },
        }
    }
}
