// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Functional code for switch types.

use crate::latest::switch::LinkFault;
use crate::latest::switch::LinkState;
use crate::latest::switch::PortMedia;
use crate::latest::switch::ReceiverPower;
use crate::latest::switch::XcvrMonitors;

impl From<dpd_types::link::LinkState> for LinkState {
    fn from(value: dpd_types::link::LinkState) -> Self {
        match value {
            dpd_types::link::LinkState::Up => LinkState::Up,
            dpd_types::link::LinkState::Down => LinkState::Down,
            dpd_types::link::LinkState::Unknown => LinkState::Unknown,
            dpd_types::link::LinkState::ConfigError(err) => {
                LinkState::ConfigError(err)
            }
            dpd_types::link::LinkState::Faulted(fault) => {
                LinkState::Faulted(fault.into())
            }
        }
    }
}

impl From<dpd_types::fault::Fault> for LinkFault {
    fn from(value: dpd_types::fault::Fault) -> Self {
        match value {
            dpd_types::fault::Fault::LinkFlap(flap) => LinkFault::Flap(flap),
            dpd_types::fault::Fault::Autoneg(aneg) => LinkFault::Autoneg(aneg),
            dpd_types::fault::Fault::Injected(e) => LinkFault::Injected(e),
        }
    }
}

impl From<dpd_types::port::PortMedia> for PortMedia {
    fn from(value: dpd_types::port::PortMedia) -> Self {
        match value {
            dpd_types::port::PortMedia::Copper => PortMedia::Copper,
            dpd_types::port::PortMedia::Optical => PortMedia::Optical,
            dpd_types::port::PortMedia::None => PortMedia::None,
            dpd_types::port::PortMedia::CPU => PortMedia::Cpu,
            dpd_types::port::PortMedia::Unknown => PortMedia::Unknown,
        }
    }
}

impl From<dpd_types::transceivers::ReceiverPower> for ReceiverPower {
    fn from(value: dpd_types::transceivers::ReceiverPower) -> Self {
        match value {
            dpd_types::transceivers::ReceiverPower::Average(avg) => {
                ReceiverPower::Average(avg)
            }
            dpd_types::transceivers::ReceiverPower::PeakToPeak(peak) => {
                ReceiverPower::PeakToPeak(peak)
            }
        }
    }
}

impl From<dpd_types::transceivers::Monitors> for XcvrMonitors {
    fn from(value: dpd_types::transceivers::Monitors) -> Self {
        XcvrMonitors {
            receiver_power: value
                .receiver_power
                .map(|pow| pow.into_iter().map(ReceiverPower::from).collect()),
            transmitter_bias_current: value.transmitter_bias_current,
            transmitter_power: value.transmitter_power,
        }
    }
}
