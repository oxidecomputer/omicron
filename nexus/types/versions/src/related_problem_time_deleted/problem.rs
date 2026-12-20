// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Problem types for version `RELATED_PROBLEM_TIME_DELETED`.

use chrono::{DateTime, Utc};
use omicron_uuid_kinds::ProblemUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::v2026_11_05_00;
use crate::v2026_11_05_00::problem::ProblemState;

/// A problem that is a cause or consequence of another problem
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RelatedProblem {
    /// ID of the related problem
    #[schemars(with = "Uuid")]
    pub id: ProblemUuid,
    /// A human-readable summary of why the problems are related.
    pub reason: String,
    /// The revision of the requested problem in which this
    /// relationship was added.
    pub revision_added: u64,
    /// The current state of the related problem.
    pub state: ProblemState,
    /// If this problem has been deleted, the time at which it was deleted.
    /// If it has not been deleted, this will be `null`.
    ///
    /// Note that problems may only be deleted if they are in the `"resolved"`
    /// state, so this field will always be `null` for problems where the
    /// `state` field is `"active"`.
    pub time_deleted: Option<DateTime<Utc>>,
}

impl From<RelatedProblem> for v2026_11_05_00::problem::RelatedProblem {
    fn from(new: RelatedProblem) -> Self {
        let RelatedProblem {
            id,
            reason,
            revision_added,
            state,
            time_deleted: _,
        } = new;
        Self { id, reason, revision_added, state }
    }
}
