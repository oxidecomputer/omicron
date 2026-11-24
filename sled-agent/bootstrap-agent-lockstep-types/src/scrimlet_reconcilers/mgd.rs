// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Types for the status and results of the scrimlet reconciler responsible for
//! syncing configuration from the bootstore to mgd in the switch zone.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Status of the `mgd` scrimlet reconciler.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", tag = "status", content = "value")]
pub enum MgdReconcilerStatus {
    /// The reconcilement request failed.
    Failed(String),

    /// The reconcilement request succeeded, returning which ones were
    /// `applied` successfully and which were `not_applied`.
    Reconciled { applied: Vec<String>, not_applied: Vec<String> },
}

impl slog::KV for MgdReconcilerStatus {
    fn serialize(
        &self,
        _record: &slog::Record<'_>,
        serializer: &mut dyn slog::Serializer,
    ) -> slog::Result {
        match self {
            Self::Failed(error) => serializer.emit_str("mgd".into(), error),
            Self::Reconciled { applied, not_applied } => {
                serializer
                    .emit_usize("mgd-routers-applied".into(), applied.len())?;
                serializer.emit_usize(
                    "mgd-routers-not-applied".into(),
                    not_applied.len(),
                )
            }
        }
    }
}
