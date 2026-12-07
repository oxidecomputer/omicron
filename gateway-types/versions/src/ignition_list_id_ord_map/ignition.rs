// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use iddqd::IdOrdMap;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::v2::ignition::SpIgnitionInfo;

/// The ignition state of every SP known to MGS, keyed by SP identifier.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
pub struct IgnitionList(pub IdOrdMap<SpIgnitionInfo>);
