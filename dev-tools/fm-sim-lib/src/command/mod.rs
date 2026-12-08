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

use std::fmt;

use clap::Subcommand;
use nexus_fm_simulation::{SimState, SimStateBuilder};

use crate::{SimError, Simulator};

mod time;

pub(crate) use time::{TimeMutate, TimeQuery};

/// A command that reads some aspect of simulator state, as a string.
pub(crate) trait Query: fmt::Debug {
    fn run(&self, state: &SimState) -> Result<String, SimError>;
}

/// A command that mutates simulator state using a given `SimStateBuilder`, and
/// produces some output string.
pub(crate) trait Mutate: fmt::Debug {
    fn apply(&self, builder: &mut SimStateBuilder) -> Result<String, SimError>;
}

/// A verb subcommand is either a query or a mutation.
///
/// We do a bit of clap-fu here, taking the query `Q` and mutation `M` as type
/// parameters and flattening them both into a single subcommand so clap parses
/// them uniformly.
#[derive(Debug, PartialEq, Subcommand)]
pub(crate) enum Verb<Q: Subcommand + Query, M: Subcommand + Mutate> {
    #[command(flatten)]
    Query(Q),
    #[command(flatten)]
    Mutate(M),
}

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

/// Runs one verb command against the current state.
///
/// A query runs against the current state and changes nothing else. A
/// mutation goes through [`Simulator::mutate`], which adds the state it
/// produces to the session's history.
fn run_verb<Q, M>(
    sim: &mut Simulator,
    line: &str,
    verb: Verb<Q, M>,
) -> Result<String, SimError>
where
    Q: Subcommand + Query,
    M: Subcommand + Mutate,
{
    match verb {
        Verb::Query(query) => query.run(sim.current()),
        Verb::Mutate(mutate) => sim.mutate(line, &mutate),
    }
}
