// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! The `op` noun: the log of what made each state current.

use clap::Subcommand;

use crate::{
    SessionError, SimOp, SimOpId, SimOpKind, SimStateOrigin, Simulator,
};

/// `op` verbs.
#[derive(Debug, PartialEq, Subcommand)]
pub(crate) enum OpCmd {
    /// Show the operation log.
    Log,
    /// Undo the latest operation that hasn't already been undone.
    ///
    /// This returns to the state that was current before that operation. For
    /// example, if the log ends in [..., X, Y, Z], an undo returns to the state
    /// that was current after Y, a second undo returns to the state that was
    /// current after X, and so on.
    ///
    /// The undo operation is itself added to the log as a new operation, so
    /// after one undo the log looks like [..., X, Y, Z, undo]. An undo is never
    /// undone: a later undo simply skips it, along with the operation it undid.
    /// In this example, a second undo skips the first undo and Z, undoes Y, and
    /// returns to the state that was current after X.
    Undo,
    /// Redo the operation that was most recently undone.
    ///
    /// This returns to the state that was current before the latest undo not
    /// already redone. For example, after operations [..., X, Y, Z] and then
    /// two undos, the first redo returns to the state that was current after Y,
    /// and a second redo to the state that was current after Z.
    ///
    /// The redo is itself added to the log as a new operation. There is
    /// nothing to redo once any operation other than an undo or redo follows
    /// the undos.
    Redo,
    /// Return to the state that was current after the given operation.
    ///
    /// The restore is itself added to the log as a new operation, so it can
    /// be undone.
    Restore {
        /// The requested operation's id.
        op: SimOpId,
    },
}

/// Runs an `op` command.
pub(crate) fn run(
    sim: &mut Simulator,
    cmd: OpCmd,
) -> Result<String, SessionError> {
    match cmd {
        OpCmd::Log => Ok(log(sim)),
        OpCmd::Undo => {
            let undone = sim.undo()?;
            Ok(format!("undid op {undone}, now at state {}", sim.current_id()))
        }
        OpCmd::Redo => {
            let redone = sim.redo()?;
            Ok(format!("redid op {redone}, now at state {}", sim.current_id()))
        }
        OpCmd::Restore { op } => {
            sim.restore(op)?;
            Ok(format!(
                "restored to op {op}, now at state {}",
                sim.current_id()
            ))
        }
    }
}

/// One line saying what `op` did.
fn describe(sim: &Simulator, op: &SimOp) -> String {
    let current = op.current;
    match op.kind {
        SimOpKind::Start => "start session".to_owned(),
        SimOpKind::StateAdd => {
            let node = sim
                .node(current)
                .expect("an operation's current state always exists");
            match &node.origin {
                SimStateOrigin::Root => format!("add state {current}: (root)"),
                SimStateOrigin::Command { line, .. } => {
                    format!("add state {current}: {line}")
                }
            }
        }
        SimOpKind::StateSwitch => format!("switch to state {current}"),
        SimOpKind::Step { direction, subject, .. } => {
            format!("{direction} op {subject}, to state {current}")
        }
        SimOpKind::Restore { target } => {
            format!("restore op {target}, to state {current}")
        }
    }
}

/// `op log`: the operation log, newest first.
fn log(sim: &Simulator) -> String {
    // Ids are right-aligned to the width of the last one, which is the widest.
    let width = sim.last_op_id().to_string().len();
    let rows = sim
        .ops()
        .rev()
        .map(|(id, op)| format!("{id:>width$}  {}", describe(sim, op)))
        .collect::<Vec<_>>();
    rows.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CliCommand;
    use crate::session::SessionCommand;
    use crate::test_utils::{parse_err, parse_ok};

    #[test]
    fn op_commands_parse() {
        let op = |cmd| CliCommand::Session(SessionCommand::Op(cmd));
        let restore = |id| op(OpCmd::Restore { op: SimOpId::new(id) });

        assert_eq!(parse_ok("op log"), op(OpCmd::Log));
        assert_eq!(parse_ok("op undo"), op(OpCmd::Undo));
        assert_eq!(parse_ok("op redo"), op(OpCmd::Redo));
        assert_eq!(parse_ok("op restore 0"), restore(0));
        assert_eq!(parse_ok("op restore 7"), restore(7));

        parse_err(&[
            "op",
            "op restore",
            "op restore first",
            "op restore -1",
            "op log extra",
            "op undo 2",
            "op redo extra",
            "op frobnicate",
        ]);
    }
}
