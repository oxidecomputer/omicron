// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::v1::update::UpdateTargets;

/// Parameters for aborting running updates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AbortUpdateParams {
    /// The service processors whose updates should be aborted.
    pub targets: UpdateTargets,
    /// A human-readable reason for the abort, recorded in each aborted
    /// update's progress. Defaults to "Aborted via commissioning API".
    #[serde(default)]
    pub message: Option<String>,
}
