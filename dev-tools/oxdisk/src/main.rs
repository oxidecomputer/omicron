// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Reports a sled's disk bays and the NVMe disks in them.
//!
//! `oxdisk` reads the hardware itself, through the same `sled-hardware` code
//! that sled-agent uses. It does not need sled-agent, or any other part of
//! the control plane, to be running.

use anyhow::Context;
use clap::Args;
use clap::Parser;
use clap::Subcommand;
use slog::Drain;
use slog::Level;
use slog::Logger;
use slog::o;
use std::io::Write;

mod display;
mod report;

use report::Report;

/// Report a sled's disk bays and the NVMe disks in them
#[derive(Debug, Parser)]
#[command(version)]
struct Cli {
    /// Log debug messages to stderr, rather than only warnings
    #[arg(short, long, global = true)]
    verbose: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// List every disk bay and what occupies it
    List(ReportArgs),
    /// Show the SMART / Health Information log page of each disk
    Health(ReportArgs),
}

#[derive(Debug, Args)]
struct ReportArgs {
    /// Print everything known about each bay as JSON. The JSON is the same
    /// for every subcommand.
    #[arg(long)]
    json: bool,

    /// Only report the bays at these locations, such as N5 or "M.2 East"
    locations: Vec<String>,
}

fn main() -> anyhow::Result<()> {
    sigpipe::reset();

    let cli = Cli::parse();
    let log = logger(cli.verbose);

    let scan = sled_hardware::scan_disks(&log)
        .context("failed to read the disk bays")?;
    let mut report = Report::from_scan(&scan);

    let (args, render): (_, fn(&Report) -> String) = match &cli.command {
        Command::List(args) => (args, display::list),
        Command::Health(args) => (args, display::health),
    };
    report.retain_locations(&args.locations)?;
    let output = if args.json {
        let mut json = serde_json::to_string_pretty(&report)?;
        json.push('\n');
        json
    } else {
        render(&report)
    };
    std::io::stdout().write_all(output.as_bytes())?;
    Ok(())
}

fn logger(verbose: bool) -> Logger {
    let decorator = slog_term::PlainSyncDecorator::new(std::io::stderr());
    let drain = slog_term::FullFormat::new(decorator).build().fuse();
    let level = if verbose { Level::Debug } else { Level::Warning };
    let drain = slog::LevelFilter::new(drain, level).fuse();
    Logger::root(drain, o!())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_is_well_formed() {
        Cli::command().debug_assert();
    }

    #[test]
    fn cli_parses_locations_and_flags() {
        let cli = Cli::try_parse_from([
            "oxdisk", "health", "--json", "N5", "M.2 East", "-v",
        ])
        .unwrap();
        assert!(cli.verbose);
        let Command::Health(args) = cli.command else {
            panic!("unexpected command: {:?}", cli.command);
        };
        assert!(args.json);
        assert_eq!(args.locations, ["N5", "M.2 East"]);
    }
}
