// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::latest::ignition::{
    IgnitionCommand, SpIgnition, SpIgnitionSystemType,
};

impl From<gateway_messages::IgnitionState> for SpIgnition {
    fn from(state: gateway_messages::IgnitionState) -> Self {
        use gateway_messages::ignition::SystemPowerState;

        if let Some(target_state) = state.target {
            Self::Present {
                id: target_state.system_type.into(),
                power: matches!(
                    target_state.power_state,
                    SystemPowerState::On | SystemPowerState::PoweringOn
                ),
                ctrl_detect_0: target_state.controller0_present,
                ctrl_detect_1: target_state.controller1_present,
                flt_a3: target_state.faults.power_a3,
                flt_a2: target_state.faults.power_a2,
                flt_rot: target_state.faults.rot,
                flt_sp: target_state.faults.sp,
            }
        } else {
            Self::Absent
        }
    }
}

impl SpIgnition {
    /// Returns `true` if there is a SP present in this slot and it is powered
    /// on.
    pub fn is_sp_running(&self) -> bool {
        match self {
            Self::Present { power, .. } => *power, // ...better go catch it!
            Self::Absent => false,
        }
    }

    /// Returns `true` if the SP fault bit is set.
    pub fn is_sp_faulted(&self) -> bool {
        match self {
            Self::Present { flt_sp, .. } => *flt_sp,
            Self::Absent => false,
        }
    }
}

impl From<gateway_messages::ignition::SystemType> for SpIgnitionSystemType {
    fn from(st: gateway_messages::ignition::SystemType) -> Self {
        use gateway_messages::ignition::SystemType;
        match st {
            SystemType::Gimlet => Self::Gimlet,
            SystemType::Sidecar => Self::Sidecar,
            SystemType::Psc => Self::Psc,
            SystemType::Unknown(id) => Self::Unknown { id },
            SystemType::Cosmo => Self::Cosmo,
        }
    }
}

impl SpIgnitionSystemType {
    /// Returns `true` if this is a sled.
    ///
    /// Returns `false` for sidecars, PSCs, and unknown system types.
    pub fn is_sled(&self) -> bool {
        match self {
            Self::Gimlet | Self::Cosmo => true,
            Self::Sidecar | Self::Psc | Self::Unknown { .. } => false,
        }
    }
}

impl From<IgnitionCommand> for gateway_messages::IgnitionCommand {
    fn from(cmd: IgnitionCommand) -> Self {
        match cmd {
            IgnitionCommand::PowerOn => {
                gateway_messages::IgnitionCommand::PowerOn
            }
            IgnitionCommand::PowerOff => {
                gateway_messages::IgnitionCommand::PowerOff
            }
            IgnitionCommand::PowerReset => {
                gateway_messages::IgnitionCommand::PowerReset
            }
        }
    }
}
