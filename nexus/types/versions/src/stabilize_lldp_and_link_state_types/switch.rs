// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

use omicron_common::api::external::MacAddr;

pub use sled_agent_types_versions::v1::early_networking::LinkFec;
pub use sled_agent_types_versions::v1::early_networking::LinkSpeed;

/// Summarizes the current configuration and state of a switch data link.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq)]
pub struct SwitchLinkState {
    /// Link summary info.
    pub link: LinkView,

    /// Transceiver summary info.
    pub monitors: Option<XcvrMonitors>,
}

/// Summarizes properties of an ethernet-capable link within
/// a switch port.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct LinkView {
    /// The link's MAC address.
    pub mac: MacAddr,

    /// The link's current operational status.
    pub link_state: LinkState,

    /// True if this link is enabled.
    pub enabled: bool,

    /// True if the transceiver module has detected a media presence.
    pub presence: bool,

    /// True if this link is in KR mode, i.e., is on a cabled backplane.
    pub kr: bool,

    /// True if this link is configured to autonegotiate with its peer.
    pub autoneg: bool,

    /// Current state in the autonegotiation/link-training
    /// finite state machine.
    pub fsm_state: String,

    /// The speed of the link.
    pub speed: LinkSpeed,

    /// The error-correction scheme for this link.
    ///
    /// Absent if a default scheme was requested, but that default
    /// has not yet been determined for the link.
    pub fec: Option<LinkFec>,

    /// The physical media underlying this link.
    pub media: PortMedia,
}

/// The state of a data link with a peer.
#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq, Clone)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum LinkState {
    /// An error was encountered while trying to configure the link in the
    /// switch hardware.
    ConfigError(String),
    /// The link is up.
    Up,
    /// The link is down.
    Down,
    /// The link is offline due to a fault.
    Faulted(LinkFault),
    /// The link's state is not known.
    Unknown,
}

/// Contextualizes a link's failure mode.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum LinkFault {
    /// The link is excessively toggling between "Up" and "Down" states.
    /// This may indicate marginal hardware or an unstable peer.
    Flap(String),

    /// The link's auto-negotiation / link training state machine is
    /// frequently restarting.
    /// Try inspecting the cable, transceiver, and peer configuration.
    Autoneg(String),

    /// The failure was artificially injected, likely for testing purposes.
    Injected(String),
}

/// Physical medium for the link.
#[derive(
    Clone, Copy, PartialEq, Eq, Debug, Deserialize, Serialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum PortMedia {
    Copper,
    Optical,
    Cpu,
    None,
    Unknown,
}

/// Transceiver monitor information.
///
/// A field may be omitted if the module doesn't implement it.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct XcvrMonitors {
    /// The measured input optical power in milliwatts.
    pub receiver_power: Option<Vec<ReceiverPower>>,

    /// The output laser bias current in milliamps.
    pub transmitter_bias_current: Option<Vec<f32>>,

    /// The measured output optical power in milliwatts.
    pub transmitter_power: Option<Vec<f32>>,
}

/// A transceiver power measurement.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum ReceiverPower {
    /// Average optical power in milliwatts.
    Average(f32),

    /// Peak to peak "Optical Modulation Amplitude" measurement in milliwatts.
    ///
    /// A value of zero may actually mean there is no measurement.
    /// The SFF-8636 spec uses the same flag for both cases:
    ///
    /// > "If the bit is set, the average power is monitored. If not, received
    ///   power measurement is not supported, or OMA is monitored."
    PeakToPeak(f32),
}

impl From<SwitchLinkState> for crate::v2025_11_20_00::switch::SwitchLinkState {
    fn from(SwitchLinkState { link, monitors }: SwitchLinkState) -> Self {
        let link_state = match link.link_state {
            LinkState::Up => json!("up"),
            LinkState::Down => json!("down"),
            LinkState::Unknown => json!("unknown"),
            LinkState::ConfigError(e) => json!({ "config_error": e }),
            LinkState::Faulted(LinkFault::Flap(e)) => {
                json!({ "faulted": {
                    "LinkFlap": e
                }})
            }
            LinkState::Faulted(LinkFault::Autoneg(e)) => {
                json!({ "faulted": {
                    "Autoneg": e
                }})
            }
            LinkState::Faulted(LinkFault::Injected(e)) => {
                json!({ "faulted": {
                    "Injected": e
                }})
            }
        };

        let speed = match link.speed {
            LinkSpeed::Speed0G => "Speed0G",
            LinkSpeed::Speed1G => "Speed1G",
            LinkSpeed::Speed10G => "Speed10G",
            LinkSpeed::Speed25G => "Speed25G",
            LinkSpeed::Speed40G => "Speed40G",
            LinkSpeed::Speed50G => "Speed50G",
            LinkSpeed::Speed100G => "Speed100G",
            LinkSpeed::Speed200G => "Speed200G",
            LinkSpeed::Speed400G => "Speed400G",
        };

        let media = match link.media {
            PortMedia::Copper => "Copper",
            PortMedia::Optical => "Optical",
            PortMedia::Cpu => "CPU",
            PortMedia::None => "None",
            PortMedia::Unknown => "Unknown",
        };

        let fec = link.fec.map(|fec| match fec {
            LinkFec::Rs => "RS",
            LinkFec::Firecode => "Firecode",
            LinkFec::None => "None",
        });

        let mut link = json!({
            "address": { "a": link.mac.0.into_array() },
            "link_state": link_state,
            "enabled": link.enabled,
            "presence": link.presence,
            "kr": link.kr,
            "autoneg": link.autoneg,
            "fsm_state": link.fsm_state,
            "speed": speed,
            "media": media,
        });

        if let Some(fec) = fec {
            link.as_object_mut().unwrap().insert("fec".to_string(), json!(fec));
        }

        let monitors = monitors.map(|m| {
            let rx_pwr = m
                .receiver_power
                .unwrap_or_default()
                .into_iter()
                .map(|p| match p {
                    ReceiverPower::Average(mw) => json!({ "average": mw }),
                    ReceiverPower::PeakToPeak(mw) => {
                        json!({ "peak_to_peak": mw })
                    }
                })
                .collect::<Vec<_>>();
            let tx_pwr = m.transmitter_power.unwrap_or_default();
            let bias = m.transmitter_bias_current.unwrap_or_default();

            json!({
                "receiver_power": rx_pwr,
                "transmitter_bias_current": bias,
                "transmitter_power": tx_pwr,
            })
        });

        Self { link, monitors }
    }
}

#[cfg(test)]
mod switch_type_tests {
    use std::str::FromStr;

    use omicron_common::api::external::MacAddr;

    use crate::latest::switch::LinkFec;
    use crate::latest::switch::LinkSpeed;
    use crate::latest::switch::LinkState;
    use crate::latest::switch::LinkView;
    use crate::latest::switch::PortMedia;
    use crate::latest::switch::ReceiverPower;
    use crate::latest::switch::SwitchLinkState;
    use crate::latest::switch::XcvrMonitors;
    use crate::v2025_11_20_00;

    /// Sample output from r24 prerelease running dpd-client v13 on athens:
    /// "v1/system/hardware/switch-port/qsfp0/status?rack_id=...&switch_slot=switch0"
    const LINK_STATUS: &str = r#"
{
  "link": {
    "address": {
      "a": [
        168,
        64,
        37,
        7,
        86,
        35
      ]
    },
    "asic_id": 320,
    "autoneg": false,
    "enabled": true,
    "fec": "RS",
    "fsm_state": "LinkUp",
    "ipv6_enabled": false,
    "kr": false,
    "link_id": 0,
    "link_state": "up",
    "media": "Optical",
    "port_id": "qsfp0",
    "prbs": "Mission",
    "presence": true,
    "speed": "Speed100G",
    "tofino_connector": 33
  },
  "monitors": {
    "receiver_power": [
      {
        "average": 1.0734000205993652
      },
      {
        "average": 1.0712000131607056
      },
      {
        "average": 1.0529999732971191
      },
      {
        "average": 0.9973000288009644
      }
    ],
    "supply_voltage": 3.370699882507324,
    "temperature": 30.8515625,
    "transmitter_bias_current": [
      47.880001068115234,
      47.880001068115234,
      47.880001068115234,
      47.880001068115234
    ],
    "transmitter_power": [
      0.9277000427246094,
      0.8987000584602356,
      0.9284000396728516,
      0.9650999903678894
    ]
  }
}
"#;

    /// Verifies the typed version converts properly back into a subset
    /// of the former untyped version.
    ///
    /// In stabilizing this API, we're only keeping the fields used by
    /// the oxide CLI as of writing.
    ///
    /// The remaining fields are unstable and not worth committing to.
    #[test]
    fn legacy_conversion() -> anyhow::Result<()> {
        const LINK_KEYS: &[&str] = &[
            "address",
            "autoneg",
            "enabled",
            "fec",
            "fsm_state",
            "kr",
            "link_state",
            "media",
            "presence",
            "speed",
        ];

        const MONITOR_KEYS: &[&str] = &[
            "receiver_power",
            "transmitter_bias_current",
            "transmitter_power",
        ];

        let mut old_state: v2025_11_20_00::switch::SwitchLinkState =
            serde_json::from_str(LINK_STATUS)?;
        old_state
            .link
            .as_object_mut()
            .unwrap()
            .retain(|key, _| LINK_KEYS.contains(&key.as_str()));
        old_state
            .monitors
            .as_mut()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .retain(|key, _| MONITOR_KEYS.contains(&key.as_str()));

        let new_state = SwitchLinkState {
            link: LinkView {
                mac: MacAddr::from_str("a8:40:25:07:56:23")?,
                link_state: LinkState::Up,
                enabled: true,
                presence: true,
                kr: false,
                autoneg: false,
                fsm_state: "LinkUp".to_string(),
                speed: LinkSpeed::Speed100G,
                fec: Some(LinkFec::Rs),
                media: PortMedia::Optical,
            },
            monitors: Some(XcvrMonitors {
                receiver_power: Some(vec![
                    ReceiverPower::Average(1.0734000205993652),
                    ReceiverPower::Average(1.0712000131607056),
                    ReceiverPower::Average(1.0529999732971191),
                    ReceiverPower::Average(0.9973000288009644),
                ]),
                transmitter_bias_current: Some(vec![
                    47.880001068115234,
                    47.880001068115234,
                    47.880001068115234,
                    47.880001068115234,
                ]),
                transmitter_power: Some(vec![
                    0.9277000427246094,
                    0.8987000584602356,
                    0.9284000396728516,
                    0.9650999903678894,
                ]),
            }),
        };

        assert_eq!(
            v2025_11_20_00::switch::SwitchLinkState::from(new_state),
            old_state,
            "conversion should be compatible"
        );

        Ok(())
    }
}
