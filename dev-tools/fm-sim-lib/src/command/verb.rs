// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Queries and mutations: the two kinds of verb, the traits they implement,
//! and [`Verb`], which holds either kind for one noun.

use std::fmt;

use clap::Subcommand;
use nexus_fm_simulation::{SimState, SimStateBuilder};

use crate::{SimError, Simulator};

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

/// Dispatches a verb command against the current state.
pub(super) fn run_verb<Q, M>(
    sim: &mut Simulator,
    line: &str,
    verb: Verb<Q, M>,
) -> Result<String, SimError>
where
    Q: Subcommand + Query,
    M: Subcommand + Mutate,
{
    match verb {
        Verb::Query(query) => sim.query(&query),
        Verb::Mutate(mutate) => sim.mutate(line, &mutate),
    }
}
