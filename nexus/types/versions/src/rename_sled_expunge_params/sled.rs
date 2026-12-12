// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::v2026_12_08_00;
use crate::v2026_12_08_00::sled::SledExpungeLimitOverrides;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Parameters for expunging a sled
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
pub struct SledExpunge {
    /// Serial number of the sled to expunge
    ///
    /// This must exactly match the serial number of the sled in the path. It
    /// confirms that the caller means to expunge that sled.
    pub serial: String,
    /// Optional overrides for limits on this operation
    ///
    /// Overriding limits is dangerous and should only be done at the direction
    /// of Oxide support.
    #[serde(default)]
    pub override_limits: SledExpungeLimitOverrides,
}

impl From<v2026_12_08_00::sled::SledExpungeParams> for SledExpunge {
    fn from(old: v2026_12_08_00::sled::SledExpungeParams) -> Self {
        Self { serial: old.serial, override_limits: old.override_limits }
    }
}
