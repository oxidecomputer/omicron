// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Renders a [`Report`] as text for people to read.

use crate::report::Bay;
use crate::report::BayKind;
use crate::report::Disk;
use crate::report::Health;
use crate::report::Occupant;
use crate::report::Report;
use crate::report::Unreadable;
use crate::report::Unusable;
use sled_agent_types::disk::DiskIdentity;
use sled_hardware::NvmeCriticalWarnings;
use sled_hardware::NvmeEnduranceGroupWarnings;
use sled_hardware::NvmeHealthLogPage;
use sled_hardware::UnusableReason;
use std::fmt::Write;
use tabled::Tabled;

const NONE: &str = "-";

#[derive(Tabled)]
#[tabled(rename_all = "SCREAMING_SNAKE_CASE")]
struct BayRow {
    bay: String,
    kind: &'static str,
    state: &'static str,
    vendor: String,
    model: String,
    serial: String,
    device: String,
    firmware: String,
    boot: &'static str,
    warnings: &'static str,
    details: String,
}

/// A table with one row for each bay.
pub fn list(report: &Report) -> String {
    let rows = report.bays.iter().map(|bay| {
        let mut row = BayRow {
            bay: bay.location.clone(),
            kind: match bay.kind {
                BayKind::U2 => "U.2",
                BayKind::M2 => "M.2",
            },
            state: state(&bay.occupant),
            vendor: NONE.to_string(),
            model: NONE.to_string(),
            serial: NONE.to_string(),
            device: NONE.to_string(),
            firmware: NONE.to_string(),
            boot: NONE,
            warnings: NONE,
            details: NONE.to_string(),
        };
        match &bay.occupant {
            Occupant::Empty => {}
            Occupant::Disk { disk } => {
                row.vendor = disk.vendor.clone();
                row.model = disk.model.clone();
                row.serial = disk.serial.clone();
                if let Some(name) = disk
                    .dev_path
                    .as_deref()
                    .and_then(|path| path.rsplit('/').next())
                {
                    row.device = name.to_string();
                }
                if let Some(version) = &disk.active_firmware_version {
                    row.firmware = version.clone();
                }
                row.boot = if disk.is_boot_disk { "yes" } else { "no" };
                match &disk.health {
                    Health::Read { log_page } => {
                        let warnings = warnings(log_page);
                        if warnings.is_empty() {
                            row.warnings = "none";
                        } else {
                            row.warnings = "raised";
                            row.details = warnings.join(", ");
                        }
                    }
                    Health::ReadFailed { message } => {
                        row.warnings = "unknown";
                        row.details = message.clone();
                    }
                }
            }
            Occupant::Unusable { unusable } => {
                row.details = unusable_reason(unusable);
            }
            Occupant::Unreadable { unreadable } => {
                row.details = unreadable.error.clone();
            }
        }
        row
    });
    let table = tabled::Table::new(rows)
        .with(tabled::settings::Style::empty())
        .with(tabled::settings::Padding::new(0, 1, 0, 0))
        .to_string();
    trim_line_ends(&table)
}

/// The health log page of the disk in each bay.
pub fn health(report: &Report) -> String {
    let mut out = String::new();
    for bay in &report.bays {
        let Bay { location, kind: _, occupant } = bay;
        match occupant {
            Occupant::Empty => {
                writeln!(out, "{location}: empty").unwrap();
            }
            Occupant::Disk { disk } => {
                let Disk { vendor, model, serial, .. } = &**disk;
                writeln!(out, "{location}: {vendor} {model} {serial}").unwrap();
                write_fields(&mut out, &health_fields(&disk.health));
            }
            Occupant::Unusable { unusable } => {
                let reason = unusable_reason(unusable);
                writeln!(out, "{location}: unusable: {reason}").unwrap();
            }
            Occupant::Unreadable { unreadable } => {
                let Unreadable { driver: _, error } = unreadable;
                writeln!(out, "{location}: unreadable: {error}").unwrap();
            }
        }
    }
    out
}

fn state(occupant: &Occupant) -> &'static str {
    match occupant {
        Occupant::Empty => "empty",
        Occupant::Disk { .. } => "disk",
        Occupant::Unusable { .. } => "unusable",
        Occupant::Unreadable { .. } => "unreadable",
    }
}

fn unusable_reason(unusable: &Unusable) -> String {
    match &unusable.reason {
        UnusableReason::NoDriver => "no driver attached".to_string(),
        UnusableReason::NotNvme { driver } => {
            format!("not an NVMe device (driver {driver})")
        }
        UnusableReason::NoUsableNamespace => "no usable namespace".to_string(),
        UnusableReason::MultipleNamespaces { count } => {
            format!("{count} usable namespaces")
        }
        UnusableReason::DuplicateIdentity { identity, kept_in } => {
            let DiskIdentity { vendor, model, serial } = identity;
            format!(
                "same identity as the disk in {kept_in} \
             ({vendor} {model} {serial})"
            )
        }
    }
}

/// The names of every warning the page raises.
fn warnings(page: &NvmeHealthLogPage) -> Vec<String> {
    let critical = raised_critical_warnings(&page.critical_warnings)
        .into_iter()
        .map(str::to_string);
    let endurance_group = page
        .endurance_group_warnings
        .iter()
        .flat_map(raised_endurance_group_warnings)
        .map(|name| format!("endurance_group_{name}"));
    critical.chain(endurance_group).collect()
}

fn raised_critical_warnings(
    warnings: &NvmeCriticalWarnings,
) -> Vec<&'static str> {
    let NvmeCriticalWarnings {
        available_spare_low,
        temperature,
        reliability_degraded,
        read_only,
        volatile_memory_backup_failed,
        persistent_memory_region_read_only,
        indeterminate_personality_state,
    } = *warnings;
    [
        (available_spare_low, "available_spare_low"),
        (temperature, "temperature"),
        (reliability_degraded, "reliability_degraded"),
        (read_only, "read_only"),
        (
            volatile_memory_backup_failed == Some(true),
            "volatile_memory_backup_failed",
        ),
        (
            persistent_memory_region_read_only == Some(true),
            "persistent_memory_region_read_only",
        ),
        (
            indeterminate_personality_state == Some(true),
            "indeterminate_personality_state",
        ),
    ]
    .into_iter()
    .filter_map(|(raised, name)| raised.then_some(name))
    .collect()
}

fn raised_endurance_group_warnings(
    warnings: &NvmeEnduranceGroupWarnings,
) -> Vec<&'static str> {
    let NvmeEnduranceGroupWarnings {
        available_spare_low,
        reliability_degraded,
        read_only,
    } = *warnings;
    [
        (available_spare_low, "available_spare_low"),
        (reliability_degraded, "reliability_degraded"),
        (read_only, "read_only"),
    ]
    .into_iter()
    .filter_map(|(raised, name)| raised.then_some(name))
    .collect()
}

fn health_fields(health: &Health) -> Vec<(&'static str, String)> {
    let page = match health {
        Health::Read { log_page } => log_page,
        Health::ReadFailed { message } => {
            return vec![("health", format!("read failed: {message}"))];
        }
    };
    let NvmeHealthLogPage {
        time_collected,
        critical_warnings,
        endurance_group_warnings,
        temperature_kelvin,
        available_spare_percent,
        available_spare_threshold_percent,
        life_used_percent,
        data_read_bytes,
        data_written_bytes,
        host_read_commands,
        host_write_commands,
        controller_busy_minutes,
        power_cycles,
        power_on_hours,
        unsafe_shutdowns,
        media_errors,
        error_log_entries,
        warning_temperature_minutes,
        critical_temperature_minutes,
        temperature_sensors_kelvin,
        thermal_management,
    } = page;

    let raised = |names: Vec<&'static str>| {
        if names.is_empty() { "none".to_string() } else { names.join(", ") }
    };
    let minutes = |minutes: &Option<u32>| match minutes {
        Some(minutes) => format!("{minutes} minutes"),
        None => "not reported".to_string(),
    };

    let mut fields = vec![
        (
            "collected",
            time_collected.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        ),
        (
            "critical warnings",
            raised(raised_critical_warnings(critical_warnings)),
        ),
        (
            "endurance group warnings",
            match endurance_group_warnings {
                Some(warnings) => {
                    raised(raised_endurance_group_warnings(warnings))
                }
                None => "not reported".to_string(),
            },
        ),
        (
            "temperature",
            match temperature_kelvin {
                Some(kelvin) => temperature(*kelvin),
                None => "not reported".to_string(),
            },
        ),
        (
            "available spare",
            format!(
                "{available_spare_percent}% \
                 (threshold {available_spare_threshold_percent}%)"
            ),
        ),
        ("life used", format!("{life_used_percent}%")),
        ("data read", format!("{data_read_bytes} bytes")),
        ("data written", format!("{data_written_bytes} bytes")),
        ("host read commands", host_read_commands.to_string()),
        ("host write commands", host_write_commands.to_string()),
        ("controller busy time", format!("{controller_busy_minutes} minutes")),
        ("power cycles", power_cycles.to_string()),
        ("power on time", format!("{power_on_hours} hours")),
        ("unsafe shutdowns", unsafe_shutdowns.to_string()),
        ("media errors", media_errors.to_string()),
        ("error log entries", error_log_entries.to_string()),
        ("warning temperature time", minutes(warning_temperature_minutes)),
        ("critical temperature time", minutes(critical_temperature_minutes)),
    ];
    const SENSORS: [&str; 8] = [
        "temperature sensor 1",
        "temperature sensor 2",
        "temperature sensor 3",
        "temperature sensor 4",
        "temperature sensor 5",
        "temperature sensor 6",
        "temperature sensor 7",
        "temperature sensor 8",
    ];
    for (name, kelvin) in SENSORS.into_iter().zip(temperature_sensors_kelvin) {
        if let Some(kelvin) = kelvin {
            fields.push((name, temperature(*kelvin)));
        }
    }
    if let Some(thermal) = thermal_management {
        fields.extend([
            (
                "thermal management 1 transitions",
                thermal.temp1_transitions.to_string(),
            ),
            (
                "thermal management 1 time",
                format!("{} seconds", thermal.temp1_seconds),
            ),
            (
                "thermal management 2 transitions",
                thermal.temp2_transitions.to_string(),
            ),
            (
                "thermal management 2 time",
                format!("{} seconds", thermal.temp2_seconds),
            ),
        ]);
    }
    fields
}

/// Converts to Celsius as `nvmeadm` does: the controller reports whole
/// kelvins.
fn temperature(kelvin: u16) -> String {
    format!("{} C", i32::from(kelvin) - 273)
}

fn write_fields(out: &mut String, fields: &[(&'static str, String)]) {
    let width =
        fields.iter().map(|(name, _)| name.len()).max().unwrap_or(0) + 1;
    for (name, value) in fields {
        let name = format!("{name}:");
        writeln!(out, "  {name:<width$} {value}").unwrap();
    }
}

fn trim_line_ends(text: &str) -> String {
    let mut out = String::new();
    for line in text.lines() {
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::test_utils::example_report;

    #[test]
    fn list_output() {
        expectorate::assert_contents(
            "tests/output/list.txt",
            &list(&example_report()),
        );
    }

    #[test]
    fn health_output() {
        expectorate::assert_contents(
            "tests/output/health.txt",
            &health(&example_report()),
        );
    }
}
