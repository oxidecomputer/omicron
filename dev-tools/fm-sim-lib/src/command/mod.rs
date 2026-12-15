// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The simulator's command vocabulary.
//!
//! Commands are `clap` subcommands, organized noun-first with the verbs
//! under each noun. Each noun's verbs are split into two enums: queries
//! implementing the [`Query`] trait, and mutations implementing the [`Mutate`]
//! trait. [`Verb`] glues the queries and mutations together for clap, and
//! [`run_verb`] matches on it to run the half it got.

// TODO(#10209): So far there's just one noun, `time`. Subsequent PRs will add
// the rest of the vocabulary described in RFD 726.

use clap::Subcommand;

use crate::{SimError, Simulator};

mod time;
mod verb;

pub(crate) use time::{TimeMutate, TimeQuery};
pub(crate) use verb::{Mutate, Query, Verb};

use verb::run_verb;

/// The full simulation command vocabulary.
#[derive(Debug, PartialEq, Subcommand)]
pub(crate) enum SimCommand {
    /// The simulated clock.
    #[command(subcommand)]
    Time(Verb<TimeQuery, TimeMutate>),
    // TODO(#10209): add the rest of the vocabulary.
}

/// Runs one command against the current state.
pub(crate) fn run(
    sim: &mut Simulator,
    line: &str,
    cmd: SimCommand,
) -> Result<String, SimError> {
    match cmd {
        SimCommand::Time(verb) => run_verb(sim, line, verb),
    }
}
