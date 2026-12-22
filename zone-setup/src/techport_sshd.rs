// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! This is a reconciler that observes technician port addresses and reconciles
//! them as sshd listening addresses. This allows the baseline static sshd
//! config for the switch zone to start by listening only on localhost. Then as
//! this reconciler runs and observes technician port addresses, ssh listeners
//! are added for those addresses and the ssh service is refreshed when changes
//! are made.
//!
//! Only technician port addresses are reconciled as ssh listening addresses.

use anyhow::{Context, bail};
use atomicwrites::{AtomicFile, OverwriteBehavior};
use camino::Utf8Path;
use illumos_utils::svcadm::Svcadm;
use oxnet::Ipv6Net;
use slog::{Logger, error, info, warn};
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeSet;
use std::fmt;
use std::io::Write;
use std::net::Ipv6Addr;
use std::time::Duration;
use tokio::time::MissedTickBehavior;

/// Names of the illumos data links for the technician ports.
pub const TECHPORTS: [&str; 2] = ["techport0", "techport1"];

/// Path of the sshd listening configuration file.
pub const LISTEN_CONF: &str = "/etc/ssh/sshd_config.d/listen.conf";

const SSHD_CONFIG: &str = "/etc/ssh/sshd_config";

const CANDIDATE_LISTEN_CONF: &str =
    "/etc/ssh/sshd_config.d/listen.conf.candidate";

const CANDIDATE_SSHD_CONFIG: &str = "/etc/ssh/sshd_config.candidate";

/// FMRI of the SSH SMF service
const SSH_FMRI: &str = "svc:/network/ssh:default";

/// SSH binary path.
const SSHD: &str = "/usr/sbin/sshd";

/// How often we attempt to reconcile the sshd listening configuration.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(1);

const MAX_TECHPORT_LISTEN_ADDRS: usize = 15;

/// Technician port listen addresses.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TechportListenAddr {
    // Link local addresses require an interface specifier.
    LinkLocal { addr: Ipv6Addr, scope: u32 },

    // Regular addresses are standalone.
    Regular { addr: Ipv6Addr },
}

impl fmt::Debug for TechportListenAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for TechportListenAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TechportListenAddr::LinkLocal { addr, scope } => {
                write!(f, "{addr}%{scope}")
            }
            TechportListenAddr::Regular { addr } => write!(f, "{addr}"),
        }
    }
}

impl TechportListenAddr {
    pub fn new(interface: &str, addr: Ipv6Addr, scope: u32) -> Option<Self> {
        // When links have multiple addresses `getifaddrs` will report them as
        //   link0
        //   link0:1
        //   link0:2
        //   ...
        // so we handle that here.
        let link = interface.split(':').next().unwrap_or(interface);

        // Determine if this is a techport interface.
        TECHPORTS.into_iter().find(|t| *t == link)?;

        // Map onto the listening address type.
        if addr.is_unicast_link_local() {
            Some(TechportListenAddr::LinkLocal { addr, scope })
        } else {
            Some(TechportListenAddr::Regular { addr })
        }
    }
}

/// Render a set of addresses as an SSH listening config.
pub fn render_listen_conf(addrs: &BTreeSet<TechportListenAddr>) -> String {
    let mut out = String::from(
        "# This file is managed by oxide/techport-sshd \
         (zone-setup techport-sshd).\n\
         # Do not edit: it is rewritten whenever the techport addresses \
         change.\n\
         ListenAddress ::1\n",
    );
    for addr in addrs {
        out.push_str(&format!("ListenAddress {addr}\n"));
    }
    out
}

/// Get the set of technician port addresses.
fn current_tp_listen_addrs() -> anyhow::Result<BTreeSet<TechportListenAddr>> {
    let ifaddrs = nix::ifaddrs::getifaddrs().context("getifaddrs")?;
    Ok(ifaddrs
        .filter_map(|ifa| {
            let sa = *ifa.address?.as_sockaddr_in6()?;
            let addr = sa.ip();
            if addr.is_unspecified() {
                None
            } else {
                TechportListenAddr::new(
                    &ifa.interface_name,
                    addr,
                    sa.scope_id(),
                )
            }
        })
        .collect())
}

fn write_atomic(path: &Utf8Path, contents: &str) -> anyhow::Result<()> {
    AtomicFile::new(path, OverwriteBehavior::AllowOverwrite)
        .write(|f| f.write_all(contents.as_bytes()))
        .with_context(|| format!("failed writing {path} atomically"))
}

async fn validate_sshd_config(config: &Utf8Path) -> anyhow::Result<()> {
    let output = tokio::process::Command::new(SSHD)
        .arg("-t")
        .arg("-f")
        .arg(config)
        .output()
        .await
        .with_context(|| format!("running {SSHD} -t -f {config}"))?;
    if !output.status.success() {
        bail!(
            "{SSHD} -t -f {config} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim(),
        );
    }
    Ok(())
}

async fn validate_candidate(contents: &str) -> anyhow::Result<()> {
    let main = std::fs::read_to_string(SSHD_CONFIG)
        .with_context(|| format!("reading {SSHD_CONFIG}"))?;
    let include = format!("Include {LISTEN_CONF}");
    if !main.lines().any(|l| l.trim() == include) {
        bail!("{SSHD_CONFIG} does not contain \"{include}\"");
    }
    let candidate_main: String = main
        .lines()
        .map(|l| {
            if l.trim() == include {
                format!("Include {CANDIDATE_LISTEN_CONF}\n")
            } else {
                format!("{l}\n")
            }
        })
        .collect();

    write_atomic(Utf8Path::new(CANDIDATE_LISTEN_CONF), contents)?;
    write_atomic(Utf8Path::new(CANDIDATE_SSHD_CONFIG), &candidate_main)?;
    let result =
        validate_sshd_config(Utf8Path::new(CANDIDATE_SSHD_CONFIG)).await;
    let _ = std::fs::remove_file(CANDIDATE_SSHD_CONFIG);
    let _ = std::fs::remove_file(CANDIDATE_LISTEN_CONF);
    result
}

async fn apply(addrs: &BTreeSet<TechportListenAddr>) -> anyhow::Result<()> {
    let contents = render_listen_conf(addrs);

    validate_candidate(&contents).await?;

    write_atomic(Utf8Path::new(LISTEN_CONF), &contents)?;

    Svcadm::refresh_service(SSH_FMRI)
        .await
        .with_context(|| format!("refreshing {SSH_FMRI}"))?;

    Ok(())
}

struct ListenAddrSelection {
    selected: BTreeSet<TechportListenAddr>,
    dropped: Vec<TechportListenAddr>,
}

impl ListenAddrSelection {
    fn from_addrs_and_prefixes(
        addrs: BTreeSet<TechportListenAddr>,
        prefixes: &[Ipv6Net],
    ) -> Self {
        let (preferred, rest): (BTreeSet<_>, BTreeSet<_>) =
            addrs.into_iter().partition(|a| match a {
                TechportListenAddr::LinkLocal { .. } => true,
                TechportListenAddr::Regular { addr } => {
                    prefixes.iter().any(|p| p.contains(*addr))
                }
            });
        let mut addrs = preferred.into_iter().chain(rest);
        let selected = addrs.by_ref().take(MAX_TECHPORT_LISTEN_ADDRS).collect();
        let dropped = addrs.collect();
        ListenAddrSelection { selected, dropped }
    }
}

/// The reconciler entry point.
pub async fn run(log: &Logger, prefixes: &[Ipv6Net]) -> anyhow::Result<()> {
    info!(
        log, "reconciling sshd listen addresses";
        "techports" => ?TECHPORTS,
        "prefixes" => ?prefixes,
    );

    // The set of addresses sshd is currently running with.
    let mut applied: Option<BTreeSet<TechportListenAddr>> = None;

    let mut last_dropped = Vec::new();

    let mut interval = tokio::time::interval(RECONCILE_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        interval.tick().await;

        // Get the current set of techport addresses
        let ListenAddrSelection { selected: desired, dropped } =
            match current_tp_listen_addrs() {
                Ok(current) => ListenAddrSelection::from_addrs_and_prefixes(
                    current, prefixes,
                ),
                Err(e) => {
                    warn!(
                        log, "failed to read techport addresses";
                        InlineErrorChain::new(e.as_ref()),
                    );
                    continue;
                }
            };

        if !dropped.is_empty() && dropped != last_dropped {
            warn!(
                log, "too many techport addresses, not listening on some";
                "dropped" => ?dropped,
            );
        }
        last_dropped = dropped;

        // Only apply changes when a delta exists
        if applied.as_ref() == Some(&desired) {
            continue;
        }

        let addrs: Vec<String> =
            desired.iter().map(|a| a.to_string()).collect();

        // Attempt to apply the updated ssh listening config.
        match apply(&desired).await {
            Ok(()) => {
                info!(log, "updated sshd listen addresses"; "addrs" => ?addrs);
                applied = Some(desired);
            }
            Err(e) => {
                error!(
                    log, "failed to update sshd listen addresses";
                    "addrs" => ?addrs,
                    InlineErrorChain::new(e.as_ref()),
                );
                applied = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ll(addr: &str, scope: u32) -> TechportListenAddr {
        TechportListenAddr::LinkLocal { addr: addr.parse().unwrap(), scope }
    }

    #[test]
    fn accepts_only_techport_interfaces() {
        let addr: Ipv6Addr = "fe80::aa40:25ff:fe04:392".parse().unwrap();
        assert_eq!(
            TechportListenAddr::new("techport0", addr, 3),
            Some(ll("fe80::aa40:25ff:fe04:392", 3)),
        );
        assert_eq!(
            TechportListenAddr::new("techport1", addr, 4),
            Some(ll("fe80::aa40:25ff:fe04:392", 4)),
        );
        for other in ["qsfp0", "techport10", "techport", "tfportint0_0", ""] {
            assert_eq!(
                TechportListenAddr::new(other, addr, 3),
                None,
                "{other}"
            );
        }
    }

    #[test]
    fn strips_logical_interface_suffix() {
        let addr: Ipv6Addr = "fdb1:1122:3344:5566::1".parse().unwrap();
        assert_eq!(
            TechportListenAddr::new("techport0:1", addr, 3),
            Some(TechportListenAddr::Regular { addr }),
        );
        assert_eq!(TechportListenAddr::new("qsfp0:1", addr, 3), None);
        assert_eq!(TechportListenAddr::new("techport10:1", addr, 3), None);
    }

    #[test]
    fn renders_loopback_only_when_empty() {
        let conf = render_listen_conf(&BTreeSet::new());
        let listens: Vec<_> =
            conf.lines().filter(|l| l.starts_with("ListenAddress")).collect();
        assert_eq!(listens, ["ListenAddress ::1"]);
    }

    #[test]
    fn renders_scoped_link_locals() {
        let addrs = BTreeSet::from([
            ll("fe80::1", 4),
            ll("fe80::1", 3),
            TechportListenAddr::Regular {
                addr: "fdb1:1122:3344:5566::1".parse().unwrap(),
            },
        ]);
        let conf = render_listen_conf(&addrs);
        let listens: Vec<_> =
            conf.lines().filter(|l| l.starts_with("ListenAddress")).collect();
        assert_eq!(
            listens,
            [
                "ListenAddress ::1",
                "ListenAddress fe80::1%3",
                "ListenAddress fe80::1%4",
                "ListenAddress fdb1:1122:3344:5566::1",
            ]
        );
    }

    #[test]
    fn caps_non_prefix_addrs() {
        let prefix: Ipv6Net = "fdb1:a840:2504:195::/64".parse().unwrap();
        let mut addrs = BTreeSet::from([
            ll("fe80::1", 3),
            ll("fe80::2", 4),
            TechportListenAddr::Regular {
                addr: "fdb1:a840:2504:195::1".parse().unwrap(),
            },
        ]);
        for i in 0..20u16 {
            addrs.insert(TechportListenAddr::Regular {
                addr: Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, i),
            });
        }
        let ListenAddrSelection { selected, dropped } =
            ListenAddrSelection::from_addrs_and_prefixes(addrs, &[prefix]);
        assert_eq!(selected.len(), MAX_TECHPORT_LISTEN_ADDRS);
        assert_eq!(dropped.len(), 8);
        assert!(selected.contains(&ll("fe80::1", 3)));
        assert!(selected.contains(&ll("fe80::2", 4)));
        assert!(selected.contains(&TechportListenAddr::Regular {
            addr: "fdb1:a840:2504:195::1".parse().unwrap(),
        }));
    }
}
