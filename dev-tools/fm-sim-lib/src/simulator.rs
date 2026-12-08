// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The [`Simulator`] comprises a session's state history, with the
//! corresponding commands that produced each state, as well as an operation
//! log that allows undo, redo, and returning to any earlier point in the
//! session.

use std::fmt;
use std::num::ParseIntError;
use std::str::FromStr;

use clap::Subcommand;
use nexus_fm_simulation::{SimState, SimStateBuilder};
use nonempty::NonEmpty;

use crate::command::{Mutate, Query, SimCommand, Verb};
use crate::session::{SessionCommand, op, state};
use crate::{CliCommand, Error, SessionError, parse};

/// Uniquely identifies a [`SimStateNode`] within a [`Simulator`]'s history
/// tree.
///
/// States are numbered in creation order; the initial state is 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SimStateId(usize);

impl SimStateId {
    pub fn new(id: usize) -> Self {
        Self(id)
    }
}

impl fmt::Display for SimStateId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for SimStateId {
    type Err = ParseIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse().map(Self)
    }
}

/// Identifies an operation within a [`Simulator`].
///
/// Operations are numbered in the order they happened, and the operation
/// that created the simulator is 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SimOpId(usize);

impl SimOpId {
    pub fn new(id: usize) -> Self {
        Self(id)
    }

    /// The id of the operation preceding this one, if there is one.
    fn preceding(self) -> Option<Self> {
        self.0.checked_sub(1).map(Self)
    }
}

impl fmt::Display for SimOpId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for SimOpId {
    type Err = ParseIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse().map(Self)
    }
}

/// A state snapshot in the session's history.
#[derive(Debug)]
pub struct SimStateNode {
    /// The state snapshot itself.
    pub state: SimState,
    /// What produced this state.
    pub origin: SimStateOrigin,
}

/// Where a state came from.
#[derive(Debug, PartialEq, Eq)]
pub enum SimStateOrigin {
    /// The initial state, before any command has run.
    Root,
    /// The state was produced by a mutation command on some parent state.
    Command {
        /// The state the mutation ran against.
        parent: SimStateId,
        /// The mutation command, stored as a string rather than as a parsed
        /// command object, to be able to replay it verbatim.
        line: String,
    },
}

/// One entry in the operation log.
#[derive(Debug, PartialEq, Eq)]
pub struct SimOp {
    /// What the operation did.
    pub kind: SimOpKind,
    /// The state that was current after this operation.
    ///
    /// Because no state is ever discarded, returning to an earlier operation
    /// using [`Simulator::undo`], [`Simulator::redo`], or
    /// [`Simulator::restore`] just means making that operation's `current` the
    /// current state again.
    pub current: SimStateId,
}

/// Whether a [`SimOpKind::Step`] was an undo or a redo.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// The step undid an earlier operation.
    Undo,
    /// The step reversed an earlier undo operation.
    Redo,
}

impl fmt::Display for Direction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Undo => "undo".fmt(f),
            Self::Redo => "redo".fmt(f),
        }
    }
}

/// What an operation did.
#[derive(Debug, PartialEq, Eq)]
pub enum SimOpKind {
    /// The simulator was created, with the root state current.
    Start,
    /// A mutation created a state and made it current.
    StateAdd,
    /// A switch made an existing state current.
    StateSwitch,
    /// An undo or redo returned to the state that was current after `target`.
    Step {
        /// Whether this was an undo or a redo.
        ///
        /// Note that a [`Direction::Undo`] step can't apply to an undo
        /// operation, whereas a [`Direction::Redo`] step can *only* apply to an
        /// undo operation.
        direction: Direction,
        /// The operation that this step undid or redid, which is what the
        /// user sees in messages about it.
        ///
        /// For an undo, this is its subject as defined below (see documentation
        /// for [`Self::Step::target`]): the operation being undone. For a redo
        /// it isn't quite that. A redo's subject is the undo operation being
        /// reversed, which isn't the operation the user really cares about.
        /// What they actually want to see is the operation they got back, so we
        /// lie a bit and store that operation here instead: the one that undo
        /// had undone.
        subject: SimOpId,
        /// The "target" of a step is the operation that it returns to.
        ///
        /// To determine the target for a step:
        ///
        ///   - We first identify the "subject" operation, the one that the step
        ///     applies to (for an undo, the operation being undone; for a redo,
        ///     the undo operation being reversed). This is the last entry in
        ///     [`Simulator::ops`], unless that operation is also a step in the
        ///     same direction, in which case it's that step's `target`.
        ///   - Then, the target is the operation immediately preceding the
        ///     subject in [`Simulator::ops`], unless that operation is also a
        ///     step in the same direction, in which case the target is that
        ///     step's `target`.
        ///
        /// By induction, the target of an undo is never an undo, and the target
        /// of a redo is never a redo. This is what makes steps cheap: when the
        /// last operation is a step in the same direction, its target is the
        /// next subject, with no need to walk back through the log to find it.
        /// If the way this all works isn't obvious, don't worry, an example is
        /// coming.
        ///
        /// First, note that the two rules above are independent, which makes
        /// four cases:
        ///
        ///   - (A) The subject is the last operation in the log; the target is
        ///     the operation preceding the subject.
        ///   - (B) The subject is the last operation in the log; the operation
        ///     preceding the subject is a step in the same direction, so the
        ///     target is copied from it.
        ///   - (C) The last operation in the log is a step in the same
        ///     direction, so the subject is its target; the target is the
        ///     operation preceding the subject.
        ///   - (D) The last operation in the log is a step in the same
        ///     direction, so the subject is its target; the operation preceding
        ///     the subject is a step in the same direction, so the target is
        ///     copied from it.
        ///
        /// We'll refer to these cases by letter in the example.
        ///
        /// We start the simulator, add two new states, undo the last add
        /// operation, and then add one more. This gives us an op log and state
        /// history tree that look like this:
        ///
        /// ```text
        ///   Id  Operation      Current state
        ///    0  Start          0
        ///    1  StateAdd       1
        ///    2  StateAdd       2
        ///    3  Undo -> Op 1   1
        ///    4  StateAdd       3
        ///
        ///   States: (0) --- (1) -+- (2)
        ///                        |
        ///                        +- *3*
        /// ```
        ///
        /// The undo in Op 3 is case A: its subject is the last operation (prior
        /// to the undo itself being added to the log), Op 2, and its target is
        /// the preceding operation, Op 1. Now we undo twice more:
        ///
        /// ```text
        ///   Id  Operation      Current state
        ///    0  Start          0
        ///    1  StateAdd       1
        ///    2  StateAdd       2
        ///    3  Undo -> Op 1   1
        ///    4  StateAdd       3
        ///    5  Undo -> Op 1   1
        ///    6  Undo -> Op 0   0
        ///
        ///   States: *0* --- (1) -+- (2)
        ///                        |
        ///                        +- (3)
        /// ```
        ///
        /// Op 5 is case B: its subject is the last operation, Op 4, but the
        /// preceding operation, Op 3, is an undo, so Op 5 copies its target,
        /// Op 1. Op 6 is case C: the last operation, Op 5, is an undo, so
        /// Op 6's subject is that undo's target, Op 1, and its own target is
        /// the preceding operation, Op 0.
        ///
        /// Now we redo twice:
        ///
        /// ```text
        ///   Id  Operation      Current state
        ///    0  Start          0
        ///    1  StateAdd       1
        ///    2  StateAdd       2
        ///    3  Undo -> Op 1   1
        ///    4  StateAdd       3
        ///    5  Undo -> Op 1   1
        ///    6  Undo -> Op 0   0
        ///    7  Redo -> Op 5   1
        ///    8  Redo -> Op 4   3
        ///
        ///   States: (0) --- (1) -+- (2)
        ///                        |
        ///                        +- *3*
        /// ```
        ///
        /// Op 7 is case A again: its subject is the last operation, Op 6, and
        /// its target is the preceding operation, Op 5. If this looks sketchy,
        /// note that the target of a redo *can* be an undo, and that turns out
        /// to be useful immediately in the Op 8 redo. This is case C: the last
        /// operation, Op 7, is a redo, so Op 8's subject is that redo's target,
        /// Op 5 (the aforementioned undo!), and its own target is the preceding
        /// operation, Op 4.
        ///
        /// Finally, we undo twice more:
        ///
        /// ```text
        ///   Id  Operation      Current state
        ///    0  Start          0
        ///    1  StateAdd       1
        ///    2  StateAdd       2
        ///    3  Undo -> Op 1   1
        ///    4  StateAdd       3
        ///    5  Undo -> Op 1   1
        ///    6  Undo -> Op 0   0
        ///    7  Redo -> Op 5   1
        ///    8  Redo -> Op 4   3
        ///    9  Undo -> Op 7   1
        ///   10  Undo -> Op 0   0
        ///
        ///   States: *0* --- (1) -+- (2)
        ///                        |
        ///                        +- (3)
        /// ```
        ///
        /// Op 9 is case A once more: its subject is the last operation, Op 8,
        /// and its target is the preceding operation, Op 7. Here the subject
        /// and the target of an undo are both redos, which again is totally
        /// fine and good. Lastly, Op 10 is case D: the last operation, Op 9, is
        /// an undo, so Op 10's subject is that undo's target, Op 7. The
        /// operation preceding that, Op 6, is also an undo, so Op 10 copies its
        /// target, Op 0.
        ///
        /// To maintain the correct behavior described here, only
        /// [`Simulator::undo`] and [`Simulator::redo`] should write this field.
        target: SimOpId,
    },
    /// A restore returned to the state that was current after `target`.
    Restore {
        /// The operation whose state became current again. This can refer to
        /// any preceding operation in [`Simulator::ops`], and unlike the
        /// target of a [`Self::Step`], it's only used for display purposes in
        /// the CLI.
        target: SimOpId,
    },
}

/// Holds every state of the simulated world the session has produced, along
/// with the operation log. Parses and executes commands against the current
/// state.
#[derive(Debug)]
pub struct Simulator {
    /// Every state the session has produced, in creation order; the first is
    /// the root.
    states: NonEmpty<SimStateNode>,
    /// Every operation, in order. The first entry is always a
    /// [`SimOpKind::Start`]; the last entry always points to the current state.
    ops: NonEmpty<SimOp>,
}

impl Simulator {
    /// Constructs a simulator starting from the initial state.
    pub fn new() -> Self {
        let root = SimStateNode {
            state: SimState::new(),
            origin: SimStateOrigin::Root,
        };
        let start = SimOp { kind: SimOpKind::Start, current: SimStateId(0) };
        Self { states: NonEmpty::new(root), ops: NonEmpty::new(start) }
    }

    /// The id of the current state.
    pub fn current_id(&self) -> SimStateId {
        self.ops.last().current
    }

    /// The current state.
    pub fn current(&self) -> &SimState {
        &self.states[self.current_id().0].state
    }

    /// The node containing the state with the given id.
    pub fn node(&self, id: SimStateId) -> Result<&SimStateNode, SessionError> {
        self.states.get(id.0).ok_or(SessionError::NoSuchState(id))
    }

    /// Every node and its id, in creation order.
    pub fn nodes(
        &self,
    ) -> impl DoubleEndedIterator<Item = (SimStateId, &SimStateNode)>
    + ExactSizeIterator {
        self.states
            .iter()
            .enumerate()
            .map(|(index, node)| (SimStateId(index), node))
    }

    /// The operation with this id.
    pub fn op(&self, id: SimOpId) -> Result<&SimOp, SessionError> {
        self.ops.get(id.0).ok_or(SessionError::NoSuchOp(id))
    }

    /// Every operation and its id, oldest first.
    pub fn ops(
        &self,
    ) -> impl DoubleEndedIterator<Item = (SimOpId, &SimOp)> + ExactSizeIterator
    {
        self.ops.iter().enumerate().map(|(index, op)| (SimOpId(index), op))
    }

    /// Parses `line` as a command and executes it.
    pub fn run(&mut self, line: &str) -> Result<String, Error> {
        let line = line.trim();
        match parse(line)? {
            CliCommand::Sim(SimCommand::Time(verb)) => self.verb(line, verb),
            CliCommand::Session(SessionCommand::State(cmd)) => {
                state::run(self, cmd)
            }
            CliCommand::Session(SessionCommand::Op(cmd)) => op::run(self, cmd),
        }
    }

    /// Runs one verb command against the current state.
    ///
    /// A query runs against the current state and changes nothing else. A
    /// mutation adds the state it produced as a child of the current state,
    /// recording `line` as that state's origin, and makes it current. A
    /// failed verb is recorded nowhere and changes nothing.
    fn verb<Q, M>(
        &mut self,
        line: &str,
        verb: Verb<Q, M>,
    ) -> Result<String, Error>
    where
        Q: Subcommand + Query,
        M: Subcommand + Mutate,
    {
        match verb {
            Verb::Query(query) => Ok(query.run(self.current())?),
            Verb::Mutate(mutate) => {
                let mut builder = SimStateBuilder::from_state(self.current());
                let output = mutate.apply(&mut builder)?;
                // Record the mutation command as the origin for the new state.
                let origin = SimStateOrigin::Command {
                    parent: self.current_id(),
                    line: line.to_owned(),
                };
                self.states
                    .push(SimStateNode { state: builder.build(), origin });
                self.push_op(
                    SimOpKind::StateAdd,
                    SimStateId(self.states.len() - 1),
                );
                Ok(output)
            }
        }
    }

    /// Appends a [`SimOpKind::StateSwitch`] to the operation log, which makes
    /// the given `state` current.
    ///
    /// Returns [`SessionError::NoSuchState`] and leaves the current state
    /// unchanged if the session has no state with the given id.
    pub fn switch(&mut self, state: SimStateId) -> Result<(), SessionError> {
        // Validate that the state exists first.
        let _ = self.node(state)?;
        self.push_op(SimOpKind::StateSwitch, state);
        Ok(())
    }

    /// Undoes an operation, making the state that was current before the
    /// operation current again. Multiple undo works like you'd hope: if you
    /// undo three times, it will undo the last three operations (rather than
    /// undoing, redoing, and then undoing again).
    ///
    /// This appends a [`SimOpKind::Step`] with [`Direction::Undo`] to the log;
    /// see [`SimOpKind::Step::target`] for how the subject and target are
    /// chosen.
    ///
    /// Returns the operation that was undone, or
    /// [`SessionError::NothingToUndo`] if there's no operation left to undo.
    pub fn undo(&mut self) -> Result<SimOpId, SessionError> {
        let subject = self.follow(Direction::Undo, self.last_op_id());
        let target = self.follow(
            Direction::Undo,
            subject.preceding().ok_or(SessionError::NothingToUndo)?,
        );
        self.push_step(Direction::Undo, subject, target);
        Ok(subject)
    }

    /// Redoes an operation that was previously undone, making the state that
    /// was current before the undo operation current again. Multiple redo works
    /// like you'd hope: if you undo three times and redo three times, you'll
    /// end up at the state you started with.
    ///
    /// This appends a [`SimOpKind::Step`] with [`Direction::Redo`] to the log;
    /// see [`SimOpKind::Step::target`] for how the subject and target are
    /// chosen.
    ///
    /// Returns the operation that was redone, or
    /// [`SessionError::NothingToRedo`] if there's no undo left to redo.
    pub fn redo(&mut self) -> Result<SimOpId, SessionError> {
        let subject = self.follow(Direction::Redo, self.last_op_id());
        // The subject of a redo has to be an undo. The operation that the
        // original undo undid is the operation we report as being redone.
        let SimOpKind::Step {
            direction: Direction::Undo, subject: redone, ..
        } = self.at(subject).kind
        else {
            return Err(SessionError::NothingToRedo);
        };
        let target = self.follow(
            Direction::Redo,
            subject.preceding().expect("an undo is never the first operation"),
        );
        self.push_step(Direction::Redo, redone, target);
        Ok(redone)
    }

    /// Makes the state that was current after the given `target` operation
    /// current again.
    ///
    /// Returns [`SessionError::NoSuchOp`] if the log has no operation with
    /// the given id.
    pub fn restore(&mut self, target: SimOpId) -> Result<(), SessionError> {
        let current = self.op(target)?.current;
        self.push_op(SimOpKind::Restore { target }, current);
        Ok(())
    }

    /// The id of the last operation in the log.
    ///
    /// This is `pub(crate)` because it's used to help pretty-print the
    /// operation log in op.rs.
    pub(crate) fn last_op_id(&self) -> SimOpId {
        SimOpId(self.ops.len() - 1)
    }

    /// The operation with this id, which must be in the log.
    fn at(&self, id: SimOpId) -> &SimOp {
        &self.ops[id.0]
    }

    /// Helper used in [`Self::undo`] and [`Self::redo`] to identify the subject
    /// and target of a [`SimOpKind::Step`] operation. If the operation at `id`
    /// is a step in the given `direction`, this "follows" that step to its
    /// target. Otherwise it just returns `id`.
    ///
    /// See the documentation for [`SimOpKind::Step::target`] for more details.
    fn follow(&self, direction: Direction, id: SimOpId) -> SimOpId {
        match self.at(id).kind {
            SimOpKind::Step { direction: d, target, .. } if d == direction => {
                target
            }
            _ => id,
        }
    }

    /// Appends a step in the given direction that returns to `target`, and
    /// records `subject` as the operation it undid or redid.
    fn push_step(
        &mut self,
        direction: Direction,
        subject: SimOpId,
        target: SimOpId,
    ) {
        let current = self.at(target).current;
        self.push_op(SimOpKind::Step { direction, subject, target }, current);
    }

    /// Appends an operation that makes `current` the current state.
    fn push_op(&mut self, kind: SimOpKind, current: SimStateId) {
        self.ops.push(SimOp { kind, current });
    }
}

#[cfg(test)]
mod tests {
    use assert_matches::assert_matches;
    use nexus_fm_simulation::Error as SimError;
    use nonempty::nonempty;
    use proptest::prelude::*;
    use test_strategy::proptest;

    use super::*;
    use crate::test_utils::{run_err, run_ok};

    // Note, we use `time` commands in these tests as our canonical example for
    // testing the simulator's behavior, although nothing in the tests is really
    // about simulated time per se. The `time` noun just happens to be minimal
    // and convenient, with one query and one mutation that can fail.

    /// Each state's origin, in creation order.
    fn origins(sim: &Simulator) -> Vec<&SimStateOrigin> {
        sim.nodes().map(|(_, node)| &node.origin).collect()
    }

    /// Constructs a dummy `SimStateOrigin` for some mutation command.
    fn command(parent: usize, line: &str) -> SimStateOrigin {
        SimStateOrigin::Command {
            parent: SimStateId(parent),
            line: line.to_owned(),
        }
    }

    fn start() -> SimOp {
        SimOp { kind: SimOpKind::Start, current: SimStateId(0) }
    }

    fn add(current: usize) -> SimOp {
        SimOp { kind: SimOpKind::StateAdd, current: SimStateId(current) }
    }

    fn switch(current: usize) -> SimOp {
        SimOp { kind: SimOpKind::StateSwitch, current: SimStateId(current) }
    }

    fn step(
        direction: Direction,
        subject: usize,
        target: usize,
        current: usize,
    ) -> SimOp {
        let kind = SimOpKind::Step {
            direction,
            subject: SimOpId(subject),
            target: SimOpId(target),
        };
        SimOp { kind, current: SimStateId(current) }
    }

    fn undo(subject: usize, target: usize, current: usize) -> SimOp {
        step(Direction::Undo, subject, target, current)
    }

    fn redo(subject: usize, target: usize, current: usize) -> SimOp {
        step(Direction::Redo, subject, target, current)
    }

    fn restore(target: usize, current: usize) -> SimOp {
        let kind = SimOpKind::Restore { target: SimOpId(target) };
        SimOp { kind, current: SimStateId(current) }
    }

    #[proptest]
    fn state_id_round_trips(id: usize) {
        let id = SimStateId(id);
        let parsed: SimStateId =
            id.to_string().parse().expect("a displayed id parses");
        prop_assert_eq!(parsed, id);
    }

    #[proptest]
    fn op_id_round_trips(id: usize) {
        let id = SimOpId(id);
        let parsed: SimOpId =
            id.to_string().parse().expect("a displayed id parses");
        prop_assert_eq!(parsed, id);
    }

    #[test]
    fn new_simulator_has_only_root() {
        let sim = Simulator::new();
        assert_eq!(origins(&sim), [&SimStateOrigin::Root]);
        assert_eq!(sim.current(), &SimState::new());
    }

    #[test]
    fn new_simulator_has_only_start_op() {
        let sim = Simulator::new();
        assert_eq!(sim.ops, nonempty![start()]);
    }

    #[test]
    fn query_returns_command_output() {
        let output = Simulator::new().run("time show").unwrap();
        assert_eq!(output, "1970-01-01T00:00:00Z");
    }

    #[test]
    fn mutate_returns_command_output() {
        let output = Simulator::new().run("time advance 1m").unwrap();
        assert_eq!(output, "advanced time by 1m to 1970-01-01T00:01:00Z");
    }

    #[test]
    fn mutate_adds_state_and_makes_it_current() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        assert_eq!(sim.nodes().len(), 2);
        assert_eq!(sim.current_id(), SimStateId(1));
        assert_ne!(sim.current(), &SimState::new());
    }

    #[test]
    fn mutate_appends_op() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        assert_eq!(sim.ops, nonempty![start(), add(1)]);
    }

    #[test]
    fn mutate_records_line_as_origin() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "  time advance '2m'\n");

        // The line is recorded as typed, without surrounding whitespace.
        assert_eq!(
            origins(&sim),
            [
                &SimStateOrigin::Root,
                &command(0, "time advance 1m"),
                &command(1, "time advance '2m'"),
            ]
        );
    }

    #[test]
    fn mutate_keeps_earlier_states() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        assert_eq!(sim.states[0].state, SimState::new());
    }

    #[test]
    fn node_looks_up_state_by_id() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        let node = sim.node(SimStateId(1)).expect("the mutation added it");
        assert_eq!(node.origin, command(0, "time advance 1m"));
    }

    #[test]
    fn node_fails_for_unknown_id() {
        let sim = Simulator::new();
        assert_matches!(
            sim.node(SimStateId(1)),
            Err(SessionError::NoSuchState(SimStateId(1)))
        );
    }

    #[test]
    fn op_looks_up_operation_by_id() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        let op = sim.op(SimOpId(1)).expect("the mutation appended it");
        assert_eq!(op, &add(1));
    }

    #[test]
    fn op_fails_for_unknown_id() {
        let sim = Simulator::new();
        assert_matches!(
            sim.op(SimOpId(1)),
            Err(SessionError::NoSuchOp(SimOpId(1)))
        );
    }

    #[test]
    fn errors_leave_no_trace() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        let error = run_err(&mut sim, "time advance 1000000years");
        assert_matches!(error, Error::Sim(SimError::TimeOutOfRange));
        let error = run_err(&mut sim, "state switch 2");
        assert_matches!(
            error,
            Error::Session(SessionError::NoSuchState(SimStateId(2)))
        );
        let error = run_err(&mut sim, "op restore 2");
        assert_matches!(
            error,
            Error::Session(SessionError::NoSuchOp(SimOpId(2)))
        );
        let error = run_err(&mut sim, "op redo");
        assert_matches!(error, Error::Session(SessionError::NothingToRedo));

        assert_eq!(sim.nodes().len(), 2);
        assert_eq!(sim.ops, nonempty![start(), add(1)]);
        assert_eq!(sim.current_id(), SimStateId(1));
    }

    #[test]
    fn switch_makes_state_current() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "time advance 2m");

        let output = run_ok(&mut sim, "state switch 1");
        assert_eq!(output, "switched to state 1");
        assert_eq!(sim.current_id(), SimStateId(1));
    }

    #[test]
    fn switch_appends_op() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        run_ok(&mut sim, "state switch 0");
        assert_eq!(sim.ops, nonempty![start(), add(1), switch(0)]);
    }

    #[test]
    fn mutate_after_switch_grows_branch() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "state switch 0");
        run_ok(&mut sim, "time advance 2m");

        // States 1 and 2 are both children of the root.
        assert_eq!(
            origins(&sim),
            [
                &SimStateOrigin::Root,
                &command(0, "time advance 1m"),
                &command(0, "time advance 2m"),
            ]
        );
    }

    #[test]
    fn undo_targets_preceding_operation() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        // Case A: the subject is the last operation (op 1), and the target is
        // the operation preceding it (op 0).
        run_ok(&mut sim, "op undo");
        assert_eq!(sim.ops, nonempty![start(), add(1), undo(1, 0, 0)]);
    }

    #[test]
    fn undo_copies_target_of_preceding_undo() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "time advance 2m");

        // Case B: the subject is the last operation (op 3). The operation
        // preceding it (op 2) is an undo, so the target is copied from it.
        run_ok(&mut sim, "op undo");
        assert_eq!(
            sim.ops,
            nonempty![start(), add(1), undo(1, 0, 0), add(2), undo(3, 0, 0)]
        );
    }

    #[test]
    fn repeated_undo_targets_preceding_operation() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "time advance 2m");
        run_ok(&mut sim, "op undo");

        // Case C: the last operation (op 3) is an undo, so the subject is its
        // target (op 1), and the target is the operation preceding that
        // (op 0).
        run_ok(&mut sim, "op undo");
        assert_eq!(
            sim.ops,
            nonempty![start(), add(1), add(2), undo(2, 1, 1), undo(1, 0, 0)]
        );
    }

    #[test]
    fn repeated_undo_copies_target_of_preceding_undo() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op redo");
        run_ok(&mut sim, "time advance 2m");
        run_ok(&mut sim, "op undo");

        // Case D: the last operation (op 5) is an undo, so the subject is its
        // target, the redo in op 3. The operation preceding that (op 2) is
        // an undo, so the target is copied from it.
        run_ok(&mut sim, "op undo");
        assert_eq!(
            sim.ops,
            nonempty![
                start(),
                add(1),
                undo(1, 0, 0),
                redo(1, 1, 1),
                add(2),
                undo(4, 3, 1),
                undo(3, 0, 0)
            ]
        );
    }

    #[test]
    fn undo_stops_at_first_operation() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");

        let error = run_err(&mut sim, "op undo");
        assert_matches!(error, Error::Session(SessionError::NothingToUndo));
        assert_eq!(sim.ops, nonempty![start(), add(1), undo(1, 0, 0)]);
    }

    #[test]
    fn redo_can_be_undone() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "time advance 2m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op redo");
        run_ok(&mut sim, "op redo");

        run_ok(&mut sim, "op undo");
        assert_eq!(
            sim.ops,
            nonempty![
                start(),
                add(1),
                add(2),
                undo(2, 1, 1),
                undo(1, 0, 0),
                redo(1, 3, 1),
                redo(2, 2, 2),
                undo(6, 5, 1)
            ]
        );
    }

    #[test]
    fn mutate_after_undo_grows_branch() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "time advance 2m");

        // States 1 and 2 are both children of the root.
        assert_eq!(
            origins(&sim),
            [
                &SimStateOrigin::Root,
                &command(0, "time advance 1m"),
                &command(0, "time advance 2m"),
            ]
        );
    }

    #[test]
    fn redo_targets_preceding_operation() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");

        // Case A: the subject is the last operation, the undo in op 2, and
        // the target is the operation preceding it (op 1).
        run_ok(&mut sim, "op redo");
        assert_eq!(
            sim.ops,
            nonempty![start(), add(1), undo(1, 0, 0), redo(1, 1, 1)]
        );
    }

    #[test]
    fn redo_copies_target_of_preceding_redo() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op redo");
        run_ok(&mut sim, "op undo");

        // Case B: the subject is the last operation, the undo in op 4. The
        // operation preceding it (op 3) is a redo, so the target is copied
        // from it.
        run_ok(&mut sim, "op redo");
        assert_eq!(
            sim.ops,
            nonempty![
                start(),
                add(1),
                undo(1, 0, 0),
                redo(1, 1, 1),
                undo(3, 0, 0),
                redo(3, 1, 1)
            ]
        );
    }

    #[test]
    fn repeated_redo_targets_preceding_operation() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "time advance 2m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op redo");

        // Case C: the last operation (op 5) is a redo, so the subject is its
        // target, the undo in op 3, and the target is the operation
        // preceding that (op 2).
        run_ok(&mut sim, "op redo");
        assert_eq!(
            sim.ops,
            nonempty![
                start(),
                add(1),
                add(2),
                undo(2, 1, 1),
                undo(1, 0, 0),
                redo(1, 3, 1),
                redo(2, 2, 2)
            ]
        );
    }

    #[test]
    fn repeated_redo_copies_target_of_preceding_redo() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "time advance 2m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op redo");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op redo");

        // Case D: the last operation (op 7) is a redo, so the subject is its
        // target, the undo in op 5. The operation preceding that (op 4) is
        // a redo, so the target is copied from it.
        run_ok(&mut sim, "op redo");
        assert_eq!(
            sim.ops,
            nonempty![
                start(),
                add(1),
                add(2),
                undo(2, 1, 1),
                redo(2, 2, 2),
                undo(4, 1, 1),
                undo(1, 0, 0),
                redo(1, 5, 1),
                redo(4, 2, 2)
            ]
        );
    }

    #[test]
    fn redo_stops_when_no_undos_remain() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "op redo");

        let error = run_err(&mut sim, "op redo");
        assert_matches!(error, Error::Session(SessionError::NothingToRedo));
        assert_eq!(
            sim.ops,
            nonempty![start(), add(1), undo(1, 0, 0), redo(1, 1, 1)]
        );
    }

    #[test]
    fn redo_after_new_operation_fails() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "time advance 2m");

        // The last operation is neither an undo nor a redo, so there is
        // nothing to redo.
        let error = run_err(&mut sim, "op redo");
        assert_matches!(error, Error::Session(SessionError::NothingToRedo));
    }

    #[test]
    fn redo_after_query_succeeds() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");

        // A query appends no operation, so the undo is still the last one.
        run_ok(&mut sim, "time show");
        run_ok(&mut sim, "op redo");
        assert_eq!(
            sim.ops,
            nonempty![start(), add(1), undo(1, 0, 0), redo(1, 1, 1)]
        );
    }

    #[test]
    fn restore_makes_operations_state_current() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "time advance 2m");

        run_ok(&mut sim, "op restore 1");
        assert_eq!(sim.ops, nonempty![start(), add(1), add(2), restore(1, 1)]);
    }

    #[test]
    fn restore_to_last_operation_appends_op() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");

        run_ok(&mut sim, "op restore 1");
        assert_eq!(sim.ops, nonempty![start(), add(1), restore(1, 1)]);
    }

    #[test]
    fn restore_to_undo_adopts_its_state() {
        let mut sim = Simulator::new();
        run_ok(&mut sim, "time advance 1m");
        run_ok(&mut sim, "op undo");
        run_ok(&mut sim, "state switch 1");

        // Op 2 is the undo, which made the root current.
        run_ok(&mut sim, "op restore 2");
        assert_eq!(
            sim.ops,
            nonempty![start(), add(1), undo(1, 0, 0), switch(1), restore(2, 0)]
        );
    }

    #[test]
    fn parse_errors_arent_panics() {
        let mut sim = Simulator::new();
        assert_matches!(sim.run(""), Err(Error::Parse(_)));
        assert_matches!(sim.run("   "), Err(Error::Parse(_)));
        assert_matches!(sim.run("time advance soon"), Err(Error::Parse(_)));
        assert_matches!(sim.run("time advance '1h"), Err(Error::Split(_)));
        assert_eq!(sim.nodes().len(), 1);
    }
}
