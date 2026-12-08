// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use nexus_fm_simulation::TimeError;

use crate::{SimOpId, SimStateId};

/// The ways in which a command can fail, one variant per layer it can fail in.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The input line could not be split into words (e.g., an unclosed quote).
    #[error(transparent)]
    Split(#[from] shell_words::ParseError),
    /// The input line was split into words but did not parse as a command. This
    /// includes `--help`, which clap reports as an error.
    #[error(transparent)]
    Parse(#[from] clap::Error),
    /// The input line parsed as a command successfully but failed when run
    /// against the simulated environment.
    #[error(transparent)]
    Sim(#[from] SimError),
    /// The input line parsed as a command successfully but failed when run
    /// against the session's history.
    #[error(transparent)]
    Session(#[from] SessionError),
}

/// Why a command failed when run against the simulated environment, one
/// variant per noun.
#[derive(Debug, thiserror::Error)]
pub enum SimError {
    /// A `time` command failed.
    #[error(transparent)]
    Time(#[from] TimeError),
}

/// Why a session command failed.
#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    /// The session has no state with the given id.
    #[error("no such state: {0}")]
    NoSuchState(SimStateId),
    /// The operation log has no operation with the given id.
    #[error("no such operation: {0}")]
    NoSuchOp(SimOpId),
    /// The operation log has no earlier operation left to undo.
    #[error("nothing to undo")]
    NothingToUndo,
    /// The operation log has no undone operation left to redo.
    #[error("nothing to redo")]
    NothingToRedo,
}
