// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Functional code for wicket SSH authentication types.

use crate::latest::wicket_ssh_auth::WicketSshAuth;
use crate::latest::wicket_ssh_auth::WicketSshAuthKind;
use crate::latest::wicket_ssh_auth::WicketSshAuthStatus;
use crate::latest::wicket_ssh_auth::WicketSshAuthStatusSled;
use crate::latest::wicket_ssh_auth::WicketSshAuthStatusSledLatest;
use crate::latest::wicket_ssh_auth::WicketSshAuthSwitchZoneStatus;
use crate::latest::wicket_ssh_auth::WicketSshKey;
use omicron_generation_kinds::WicketSshAuthGeneration;
use sled_agent_types_versions::latest::inventory as sled_agent_types;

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
                        let WicketSshKey { public_key, description: _ } = ak;
                        public_key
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

impl WicketSshAuthStatus {
    /// Summarize the effective generation across `sleds`
    ///
    /// This is the minimum of every sled's
    /// [`WicketSshAuthStatusSledLatest::effective_generation()`]: the
    /// generation in effect in the switch zone for sleds that have one, and
    /// the persisted generation for sleds that don't. Sleds with no effective
    /// generation (unknown status, or no switch zone and nothing persisted
    /// yet) are skipped.
    ///
    /// Returns `None` if no sled has an effective generation.
    pub fn summarize_effective_generation(
        sleds: &[WicketSshAuthStatusSled],
    ) -> Option<WicketSshAuthGeneration> {
        sleds.iter().filter_map(|sled| sled.latest.effective_generation()).min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use omicron_uuid_kinds::SledUuid;

    fn no_switch_zone(
        persisted_generation: Option<WicketSshAuthGeneration>,
    ) -> WicketSshAuthStatusSledLatest {
        WicketSshAuthStatusSledLatest::Known {
            persisted_generation,
            switch_zone_status: WicketSshAuthSwitchZoneStatus::NoSwitchZone,
        }
    }

    fn switch_zone(
        persisted_generation: Option<WicketSshAuthGeneration>,
        effective_generation: WicketSshAuthGeneration,
    ) -> WicketSshAuthStatusSledLatest {
        WicketSshAuthStatusSledLatest::Known {
            persisted_generation,
            switch_zone_status: WicketSshAuthSwitchZoneStatus::SwitchZone {
                effective_generation,
                last_error: None,
            },
        }
    }

    #[test]
    fn test_sled_latest_effective_generation() {
        let g1 = WicketSshAuthGeneration::new();
        let g2 = g1.next();
        let g3 = g2.next();

        for (latest, expected) in [
            (WicketSshAuthStatusSledLatest::Unknown, None),
            (no_switch_zone(None), None),
            (no_switch_zone(Some(g2)), Some(g2)),
            // A switch zone's generation wins over the persisted generation,
            // whichever is newer. In practice the switch zone generation can
            // never be newer than the persisted generation, but our calculation
            // here doesn't know that.
            (switch_zone(Some(g3), g2), Some(g2)),
            (switch_zone(Some(g2), g3), Some(g3)),
            (switch_zone(None, g2), Some(g2)),
        ] {
            assert_eq!(
                latest.effective_generation(),
                expected,
                "unexpected effective generation for {latest:?}"
            );
        }
    }

    #[test]
    fn test_summarize_effective_generation() {
        let g1 = WicketSshAuthGeneration::new();
        let g2 = g1.next();
        let g3 = g2.next();
        let unknown = WicketSshAuthStatusSledLatest::Unknown;

        for (label, sleds, expected) in [
            ("no sleds", vec![], None),
            (
                "no sled has an effective generation",
                vec![unknown.clone(), no_switch_zone(None)],
                None,
            ),
            (
                "all sleds agree",
                vec![
                    switch_zone(Some(g2), g2),
                    switch_zone(Some(g2), g2),
                    no_switch_zone(Some(g2)),
                ],
                Some(g2),
            ),
            (
                "one switch zone is behind",
                vec![
                    switch_zone(Some(g3), g3),
                    switch_zone(Some(g3), g2),
                    no_switch_zone(Some(g3)),
                ],
                Some(g2),
            ),
            (
                "a sled without a switch zone is behind",
                vec![
                    switch_zone(Some(g3), g3),
                    switch_zone(Some(g3), g3),
                    no_switch_zone(Some(g2)),
                ],
                Some(g2),
            ),
            (
                "sleds with no effective generation are skipped",
                vec![
                    unknown.clone(),
                    no_switch_zone(None),
                    switch_zone(Some(g2), g2),
                    no_switch_zone(Some(g3)),
                ],
                Some(g2),
            ),
        ] {
            let sleds = sleds
                .into_iter()
                .map(|latest| WicketSshAuthStatusSled {
                    sled_id: SledUuid::new_v4(),
                    // `configured_generation` is not part of the effective
                    // generation calculation; it's only a reflection of what
                    // Nexus has inserted into the blueprint for each sled
                    configured_generation: WicketSshAuthGeneration::new(),
                    latest,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                WicketSshAuthStatus::summarize_effective_generation(&sleds),
                expected,
                "{label}"
            );
        }
    }
}
