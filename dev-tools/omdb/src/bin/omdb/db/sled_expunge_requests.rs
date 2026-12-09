// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::helpers::SledCubbyDisplay;
use crate::helpers::const_max_len;
use crate::helpers::datetime_rfc3339_concise;
use anyhow::Context;
use chrono::DateTime;
use chrono::Utc;
use clap::Args;
use clap::Subcommand;
use nexus_db_queries::context::OpContext;
use nexus_db_queries::db::DataStore;
use nexus_types::sled_expunge::SledExpungeAbortKind;
use nexus_types::sled_expunge::SledExpungePowerOff;
use nexus_types::sled_expunge::SledExpungePowerOffProgress;
use nexus_types::sled_expunge::SledExpungeRequest;
use nexus_types::sled_expunge::SledExpungeRequestState;
use nexus_types::sled_expunge::SledExpungeRequestStateKind;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledExpungeRequestUuid;
use omicron_uuid_kinds::SledUuid;
use std::fmt;
use tabled::Tabled;
use trust_quorum_types::types::Epoch;

#[derive(Debug, Args, Clone)]
pub(super) struct SledExpungeRequestsArgs {
    #[command(subcommand)]
    command: SledExpungeRequestsCommands,
}

#[derive(Debug, Subcommand, Clone)]
enum SledExpungeRequestsCommands {
    /// List sled expunge requests.
    ///
    /// Requests are listed in order of creation, with the oldest first.
    List(SledExpungeRequestListArgs),
    /// Show information about a sled expunge request.
    Show(SledExpungeRequestShowArgs),
}

#[derive(Debug, Args, Clone)]
struct SledExpungeRequestListArgs {
    /// Only list unfinished requests.
    #[clap(long)]
    unfinished: bool,
}

#[derive(Debug, Args, Clone)]
struct SledExpungeRequestShowArgs {
    /// The ID of the sled expunge request.
    request_id: SledExpungeRequestUuid,
}

pub(super) async fn cmd_db_sled_expunge_requests(
    opctx: &OpContext,
    datastore: &DataStore,
    args: &SledExpungeRequestsArgs,
) -> Result<(), anyhow::Error> {
    match &args.command {
        SledExpungeRequestsCommands::List(args) => {
            cmd_db_sled_expunge_requests_list(opctx, datastore, args).await
        }
        SledExpungeRequestsCommands::Show(args) => {
            cmd_db_sled_expunge_requests_show(opctx, datastore, args).await
        }
    }
}

async fn cmd_db_sled_expunge_requests_list(
    opctx: &OpContext,
    datastore: &DataStore,
    args: &SledExpungeRequestListArgs,
) -> Result<(), anyhow::Error> {
    let requests = if args.unfinished {
        datastore
            .sled_expunge_request_list_unfinished_batched(opctx)
            .await
            .context("listing unfinished sled expunge requests")?
    } else {
        datastore
            .sled_expunge_request_list_batched(opctx)
            .await
            .context("listing sled expunge requests")?
    };
    print!("{}", SledExpungeRequestsListDisplay { requests: &requests });
    Ok(())
}

async fn cmd_db_sled_expunge_requests_show(
    opctx: &OpContext,
    datastore: &DataStore,
    args: &SledExpungeRequestShowArgs,
) -> Result<(), anyhow::Error> {
    let request_id = args.request_id;
    let request = datastore
        .sled_expunge_request_get(opctx, request_id)
        .await
        .with_context(|| {
        format!("fetching sled expunge request {request_id}")
    })?;
    print!("{}", SledExpungeRequestShowDisplay { request: &request });
    Ok(())
}

struct RecordedCubbyDisplay<'a> {
    state: &'a SledExpungeRequestState,
}

impl fmt::Display for RecordedCubbyDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.state.recorded_cubby() {
            Some(cubby) => {
                SledCubbyDisplay { slot: cubby.slot, source: cubby.source }
                    .fmt(f)
            }
            None => f.write_str("-"),
        }
    }
}

enum StopReason<'a> {
    Abort { kind: SledExpungeAbortKind, reason: &'a str },
    InvariantViolation(&'a str),
}

/// State-related fields, projected for display convenience.
///
/// Each field is `None` when it is not relevant to the state.
struct StateFields<'a> {
    power_off: Option<Option<SledExpungePowerOff>>,
    last_error: Option<Option<&'a str>>,
    stop_reason: Option<StopReason<'a>>,
}

impl<'a> StateFields<'a> {
    fn new(state: &'a SledExpungeRequestState) -> Self {
        match state {
            SledExpungeRequestState::WaitingForTrustQuorum {
                cubby: _,
                last_error,
            }
            | SledExpungeRequestState::PoweringOff { cubby: _, last_error } => {
                Self {
                    power_off: None,
                    last_error: Some(last_error.as_deref()),
                    stop_reason: None,
                }
            }
            SledExpungeRequestState::Expunging { power_off, last_error } => {
                Self {
                    power_off: Some(Some(*power_off)),
                    last_error: Some(last_error.as_deref()),
                    stop_reason: None,
                }
            }
            SledExpungeRequestState::Done { power_off } => Self {
                power_off: Some(Some(*power_off)),
                last_error: None,
                stop_reason: None,
            },
            SledExpungeRequestState::Aborted { cubby: _, kind, reason } => {
                Self {
                    power_off: None,
                    last_error: None,
                    stop_reason: Some(StopReason::Abort {
                        kind: *kind,
                        reason,
                    }),
                }
            }
            SledExpungeRequestState::InvariantViolation {
                power_off,
                reason,
            } => Self {
                power_off: Some(match power_off {
                    SledExpungePowerOffProgress::Pending { cubby: _ } => None,
                    SledExpungePowerOffProgress::Settled(power_off) => {
                        Some(*power_off)
                    }
                }),
                last_error: None,
                stop_reason: Some(StopReason::InvariantViolation(reason)),
            },
        }
    }
}

struct SledExpungeRequestsListDisplay<'a> {
    requests: &'a [SledExpungeRequest],
}

impl fmt::Display for SledExpungeRequestsListDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[derive(Tabled)]
        #[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
        struct SledExpungeRequestRow<'a> {
            id: SledExpungeRequestUuid,
            rack_id: RackUuid,
            sled_id: SledUuid,
            serial: &'a str,
            cubby: RecordedCubbyDisplay<'a>,
            state: SledExpungeRequestStateKind,
            last_error: &'static str,
            tq_epoch: Epoch,
            #[tabled(display_with = "datetime_rfc3339_concise")]
            time_created: DateTime<Utc>,
            #[tabled(display_with = "datetime_rfc3339_concise")]
            time_modified: DateTime<Utc>,
        }

        let rows = self.requests.iter().map(|request| {
            let fields = StateFields::new(&request.state);
            SledExpungeRequestRow {
                id: request.id,
                rack_id: request.rack_id,
                sled_id: request.sled_id,
                serial: &request.baseboard_id.serial_number,
                cubby: RecordedCubbyDisplay { state: &request.state },
                state: request.state.kind(),
                last_error: match fields.last_error {
                    None => "-",
                    Some(None) => "no",
                    Some(Some(_)) => "yes",
                },
                tq_epoch: request.tq_epoch,
                time_created: request.time_created,
                time_modified: request.time_modified,
            }
        });
        let table = tabled::Table::new(rows)
            .with(tabled::settings::Style::empty())
            .with(tabled::settings::Padding::new(0, 1, 0, 0))
            .to_string();
        writeln!(f, "{table}")
    }
}

struct SledExpungeRequestShowDisplay<'a> {
    request: &'a SledExpungeRequest,
}

impl fmt::Display for SledExpungeRequestShowDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const ID: &str = "ID";
        const RACK_ID: &str = "rack ID";
        const SLED_ID: &str = "sled ID";
        const PART_NUMBER: &str = "baseboard part number";
        const SERIAL_NUMBER: &str = "baseboard serial number";
        const SP_SLOT: &str = "last known cubby";
        const STATE: &str = "state";
        const TQ_EPOCH: &str = "trust quorum epoch (rack membership version)";
        const POWER_OFF_OUTCOME: &str = "power-off outcome";
        const TIME_CREATED: &str = "created at";
        const TIME_MODIFIED: &str = "last modified at";
        const TIME_STATE_UPDATED: &str = "state last changed at";
        const TIME_COMPLETED: &str = "completed at";
        const GENERATION: &str = "generation";
        const LAST_ERROR: &str = "last error";
        const ABORT_REASON: &str = "abort reason";
        const INVARIANT_VIOLATION_REASON: &str = "invariant violation reason";
        const WIDTH: usize = const_max_len(&[
            ID,
            RACK_ID,
            SLED_ID,
            PART_NUMBER,
            SERIAL_NUMBER,
            SP_SLOT,
            STATE,
            ABORT_REASON,
            INVARIANT_VIOLATION_REASON,
            LAST_ERROR,
            POWER_OFF_OUTCOME,
            TQ_EPOCH,
            TIME_CREATED,
            TIME_MODIFIED,
            TIME_STATE_UPDATED,
            TIME_COMPLETED,
            GENERATION,
        ]);

        let SledExpungeRequest {
            id,
            rack_id,
            sled_id,
            hw_baseboard_id: _,
            baseboard_id,
            tq_epoch,
            state,
            time_created,
            time_modified,
            time_state_updated,
            generation,
        } = self.request;
        let part_number = &baseboard_id.part_number;
        let serial_number = &baseboard_id.serial_number;
        let sp_slot = RecordedCubbyDisplay { state };
        let StateFields { power_off, last_error, stop_reason } =
            StateFields::new(state);
        let state = state.kind();
        let time_completed = state
            .is_finished()
            .then(|| datetime_rfc3339_concise(time_state_updated));
        let time_created = datetime_rfc3339_concise(time_created);
        let time_modified = datetime_rfc3339_concise(time_modified);
        let time_state_updated = datetime_rfc3339_concise(time_state_updated);

        writeln!(f, "    {ID:>WIDTH$}: {id}")?;
        writeln!(f, "    {RACK_ID:>WIDTH$}: {rack_id}")?;
        writeln!(f, "    {SLED_ID:>WIDTH$}: {sled_id}")?;
        writeln!(f, "    {PART_NUMBER:>WIDTH$}: {part_number}")?;
        writeln!(f, "    {SERIAL_NUMBER:>WIDTH$}: {serial_number}")?;
        writeln!(f, "    {SP_SLOT:>WIDTH$}: {sp_slot}")?;
        let abort_kind = match stop_reason {
            Some(StopReason::Abort {
                kind: SledExpungeAbortKind::Operator,
                reason: _,
            }) => " (by operator)",
            Some(StopReason::Abort {
                kind: SledExpungeAbortKind::CoordinatorNotInService,
                reason: _,
            }) => " (coordinating sled not in service)",
            Some(StopReason::InvariantViolation(_)) | None => "",
        };
        writeln!(f, "    {STATE:>WIDTH$}: {state}{abort_kind}")?;
        match stop_reason {
            None => {}
            Some(StopReason::Abort { kind: _, reason }) => {
                writeln!(f, "    {ABORT_REASON:>WIDTH$}: {reason}")?;
            }
            Some(StopReason::InvariantViolation(reason)) => {
                writeln!(
                    f,
                    "    {INVARIANT_VIOLATION_REASON:>WIDTH$}: {reason}"
                )?;
            }
        }
        if let Some(last_error) = last_error {
            let last_error = last_error.unwrap_or("-");
            writeln!(f, "    {LAST_ERROR:>WIDTH$}: {last_error}")?;
        }
        if let Some(power_off) = power_off {
            let power_off_outcome =
                power_off.map_or("-", |power_off| power_off.label());
            writeln!(
                f,
                "    {POWER_OFF_OUTCOME:>WIDTH$}: {power_off_outcome}"
            )?;
        }
        writeln!(f, "    {TQ_EPOCH:>WIDTH$}: {tq_epoch}")?;
        writeln!(f, "    {TIME_CREATED:>WIDTH$}: {time_created}")?;
        writeln!(f, "    {TIME_MODIFIED:>WIDTH$}: {time_modified}")?;
        writeln!(f, "    {TIME_STATE_UPDATED:>WIDTH$}: {time_state_updated}")?;
        if let Some(time_completed) = time_completed {
            writeln!(f, "    {TIME_COMPLETED:>WIDTH$}: {time_completed}")?;
        }
        writeln!(f, "    {GENERATION:>WIDTH$}: {generation}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gateway_test_utils::setup::sim_gimlet_serial;
    use nexus_types::sled_expunge::SledExpungeCreationSpSlotSource;
    use nexus_types::sled_expunge::SledExpungePowerOffOutcome;
    use nexus_types::sled_expunge::SledExpungeRecordedCubby;
    use nexus_types::sled_expunge::SledExpungeSpSlotSource;
    use omicron_generation_kinds::SledExpungeRequestGeneration;
    use omicron_uuid_kinds::DbBaseboardUuid;
    use sled_hardware_types::BaseboardId;
    use std::collections::BTreeSet;
    use strum::VariantArray;
    use swrite::SWrite as _;
    use swrite::swrite;
    use swrite::swriteln;

    // --- List and show ---

    fn at_second(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + second, 0)
            .expect("the test timestamp is in range")
    }

    fn request(
        index: u8,
        state: SledExpungeRequestState,
    ) -> SledExpungeRequest {
        let seconds = i64::from(index) * 100;
        let (time_modified, time_state_updated) = if state.kind().is_finished()
        {
            // For a finished request, time_modified and time_state_updated are
            // the same.
            (at_second(seconds + 60), at_second(seconds + 60))
        } else {
            // For an unfinished request, they can be different.
            (at_second(seconds + 30), at_second(seconds + 20))
        };
        SledExpungeRequest {
            id: SledExpungeRequestUuid::from_u128(
                0x5e1e_0000 + u128::from(index),
            ),
            rack_id: RackUuid::from_u128(0xc0ffee),
            sled_id: SledUuid::from_u128(0x51ed_0000 + u128::from(index)),
            hw_baseboard_id: DbBaseboardUuid::from_u128(
                0xba5e_0000 + u128::from(index),
            ),
            baseboard_id: BaseboardId {
                part_number: String::from("913-0000019"),
                serial_number: sim_gimlet_serial(u16::from(index)),
            },
            tq_epoch: Epoch(u64::from(index) + 1),
            state,
            time_created: at_second(seconds),
            time_modified,
            time_state_updated,
            generation: SledExpungeRequestGeneration::from_u32(
                u32::from(index) + 1,
            ),
        }
    }

    fn sample_requests() -> Vec<SledExpungeRequest> {
        use SledExpungeCreationSpSlotSource as Creation;
        use SledExpungeSpSlotSource as Source;
        vec![
            request(
                1,
                SledExpungeRequestState::WaitingForTrustQuorum {
                    cubby: Some(SledExpungeRecordedCubby {
                        slot: 1,
                        source: Source::AtCreation(Creation::Inventory),
                    }),
                    last_error: None,
                },
            ),
            request(
                2,
                SledExpungeRequestState::PoweringOff {
                    cubby: Some(SledExpungeRecordedCubby {
                        slot: 2,
                        source: Source::AtCreation(Creation::Inventory),
                    }),
                    last_error: Some(String::from(
                        "test last error: the sled's power state is unknown",
                    )),
                },
            ),
            request(
                3,
                SledExpungeRequestState::Expunging {
                    power_off: SledExpungePowerOff::PoweredOff {
                        cubby: SledExpungeRecordedCubby {
                            slot: 3,
                            source: Source::FoundAfterAbsent,
                        },
                    },
                    last_error: None,
                },
            ),
            request(
                4,
                SledExpungeRequestState::Done {
                    power_off: SledExpungePowerOff::PoweredOff {
                        cubby: SledExpungeRecordedCubby {
                            slot: 4,
                            source: Source::AtCreation(Creation::Inventory),
                        },
                    },
                },
            ),
            request(
                5,
                SledExpungeRequestState::InvariantViolation {
                    power_off: SledExpungePowerOffProgress::Pending {
                        cubby: Some(SledExpungeRecordedCubby {
                            slot: 5,
                            source: Source::AtCreation(Creation::Inventory),
                        }),
                    },
                    reason: String::from(
                        "test invariant violation reason: the removal \
                         configuration is missing",
                    ),
                },
            ),
            request(
                6,
                SledExpungeRequestState::Expunging {
                    power_off: SledExpungePowerOff::AlreadyOff {
                        cubby: SledExpungeRecordedCubby {
                            slot: 6,
                            source: Source::Relocated,
                        },
                    },
                    last_error: None,
                },
            ),
            request(
                7,
                SledExpungeRequestState::Expunging {
                    power_off: SledExpungePowerOff::NotFound {
                        last_known_cubby: Some(SledExpungeRecordedCubby {
                            slot: 7,
                            source: Source::AtCreation(Creation::Inventory),
                        }),
                    },
                    last_error: None,
                },
            ),
            request(
                8,
                SledExpungeRequestState::Expunging {
                    power_off: SledExpungePowerOff::NotFound {
                        last_known_cubby: None,
                    },
                    last_error: Some(String::from(
                        "test last error: the sled could not be expunged",
                    )),
                },
            ),
            request(
                9,
                SledExpungeRequestState::Done {
                    power_off: SledExpungePowerOff::NotFound {
                        last_known_cubby: None,
                    },
                },
            ),
            request(
                10,
                SledExpungeRequestState::Aborted {
                    cubby: Some(SledExpungeRecordedCubby {
                        slot: 10,
                        source: Source::AtCreation(Creation::Inventory),
                    }),
                    kind: SledExpungeAbortKind::Operator,
                    reason: String::from(
                        "test abort reason: the removal configuration was \
                         aborted",
                    ),
                },
            ),
        ]
    }

    #[test]
    fn test_sled_expunge_requests_display() {
        let requests = sample_requests();

        let states: BTreeSet<&str> = requests
            .iter()
            .map(|request| request.state.kind().label())
            .collect();
        let all_states: BTreeSet<&str> = SledExpungeRequestStateKind::ALL
            .iter()
            .map(|state| state.label())
            .collect();
        assert_eq!(states, all_states, "the samples cover every state");
        let outcomes: BTreeSet<&str> = requests
            .iter()
            .filter_map(|request| request.state.settled_power_off())
            .map(|power_off| power_off.label())
            .collect();
        let all_outcomes: BTreeSet<&str> = SledExpungePowerOffOutcome::VARIANTS
            .iter()
            .map(|outcome| outcome.label())
            .collect();
        assert_eq!(
            outcomes, all_outcomes,
            "the samples cover every power-off outcome",
        );

        let mut output = String::new();
        swriteln!(output, "=== list (empty) ===");
        swrite!(output, "{}", SledExpungeRequestsListDisplay { requests: &[] });
        swriteln!(output, "=== list ===");
        swrite!(
            output,
            "{}",
            SledExpungeRequestsListDisplay { requests: &requests },
        );
        for request in [
            &requests[0],
            &requests[3],
            &requests[4],
            &requests[7],
            &requests[8],
            &requests[9],
        ] {
            swriteln!(output, "=== show: {} ===", request.state.kind());
            swrite!(output, "{}", SledExpungeRequestShowDisplay { request });
        }
        expectorate::assert_contents(
            "tests/output/sled-expunge-requests.txt",
            &output,
        );
    }
}
