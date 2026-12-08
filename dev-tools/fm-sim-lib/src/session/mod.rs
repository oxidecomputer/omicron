// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The session vocabulary: commands that act on the session (e.g. navigating
//! its history) rather than on the current simulated state.

use clap::Subcommand;

use crate::{SessionError, Simulator};

mod op;
mod state;

pub(crate) use op::OpCmd;
pub(crate) use state::StateCmd;

/// Commands that act on the session (e.g. navigating its history) rather than
/// on the current simulated state.
#[derive(Debug, PartialEq, Subcommand)]
pub(crate) enum SessionCommand {
    /// States: the tree of every state this session has produced.
    #[command(subcommand)]
    State(StateCmd),
    /// Operations: the log of what made each state current.
    #[command(subcommand)]
    Op(OpCmd),
    // TODO(#10209): Add support for the rest of the planned session commands:
    // `script`.
}

/// Runs a session command.
pub(crate) fn run(
    sim: &mut Simulator,
    cmd: SessionCommand,
) -> Result<String, SessionError> {
    match cmd {
        SessionCommand::State(cmd) => state::run(sim, cmd),
        SessionCommand::Op(cmd) => op::run(sim, cmd),
    }
}
