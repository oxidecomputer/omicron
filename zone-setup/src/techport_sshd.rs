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
use camino::Utf8Path;
use illumos_utils::svcadm::Svcadm;
use slog::{Logger, error, info, warn};
use slog_error_chain::InlineErrorChain;
use std::collections::BTreeSet;
use std::fmt;
use std::net::Ipv6Addr;
use std::time::Duration;
use tokio::time::MissedTickBehavior;

/// Names of the illumos data links for the technician ports.
pub const TECHPORTS: [&str; 2] = ["techport0", "techport1"];

/// Path of the sshd listening configuration file.
pub const LISTEN_CONF: &str = "/etc/ssh/sshd_config.d/listen.conf";

/// FMRI of the SSH SMF service
const SSH_FMRI: &str = "svc:/network/ssh:default";

/// SSH binary path.
const SSHD: &str = "/usr/sbin/sshd";

/// How often we attempt to reconcile the sshd listening configuration.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(1);

/// Technician port listen addresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TechportListenAddr {
    // Link local addresses require an interface specifier.
    LinkLocal { addr: Ipv6Addr, interface: &'static str },

    // Regular addresses are standalone.
    Regular { addr: Ipv6Addr },
}

impl fmt::Display for TechportListenAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TechportListenAddr::LinkLocal { addr, interface } => {
                write!(f, "{addr}%{interface}")
            }
            TechportListenAddr::Regular { addr } => write!(f, "{addr}"),
        }
    }
}

impl TechportListenAddr {
    pub fn new(interface: &str, addr: Ipv6Addr) -> Option<Self> {
        // When links have multiple addresses `getifaddrs` will report them as
        //   link0
        //   link0:1
        //   link0:2
        //   ...
        // so we handle that here.
        let link = interface.split(':').next().unwrap_or(interface);

        // Determine if this is a techport interface.
        let interface = TECHPORTS.into_iter().find(|t| *t == link)?;

        // Map onto the listening address type.
        if addr.is_unicast_link_local() {
            Some(TechportListenAddr::LinkLocal { addr, interface })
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
            let addr = ifa.address?.as_sockaddr_in6()?.ip();
            if addr.is_unspecified() {
                None
            } else {
                TechportListenAddr::new(&ifa.interface_name, addr)
            }
        })
        .collect())
}

fn write_atomic(path: &Utf8Path, contents: &str) -> anyhow::Result<()> {
    let tmp = path.with_extension("conf.tmp");
    std::fs::write(&tmp, contents).with_context(|| format!("writing {tmp}"))?;
    std::fs::rename(&tmp, path)
        .with_context(|| format!("renaming {tmp} to {path}"))?;
    Ok(())
}

async fn validate_sshd_config() -> anyhow::Result<()> {
    let output = tokio::process::Command::new(SSHD)
        .arg("-t")
        .output()
        .await
        .with_context(|| format!("running {SSHD} -t"))?;
    if !output.status.success() {
        bail!(
            "{SSHD} -t failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim(),
        );
    }
    Ok(())
}

async fn apply(
    addrs: &BTreeSet<TechportListenAddr>,
    last_good: &mut String,
) -> anyhow::Result<()> {
    let path = Utf8Path::new(LISTEN_CONF);
    let contents = render_listen_conf(addrs);

    write_atomic(path, &contents)?;

    // Validate the config with the latest addresses. If it fails go back to the
    // last known good config. A failing config may be due to the config itself
    // or it may be something external like an interface disappearing on us that
    // could be transient. In either case, we'll retry on the next
    // reconciliation loop. Checks are only done using sshd -t so this should
    // not be disruptive, we only refresh the service below on success.
    if let Err(e) = validate_sshd_config().await {
        write_atomic(path, last_good)
            .context("restoring listen.conf after failed validation")?;
        return Err(e);
    }

    // If we are here sshd -t succeeded, so set the last known good contents
    // to the current contents and proceed with service refresh.
    *last_good = contents;

    Svcadm::refresh_service(SSH_FMRI)
        .await
        .with_context(|| format!("refreshing {SSH_FMRI}"))?;

    Ok(())
}

/// The reconciler entry point.
pub async fn run(log: &Logger) -> anyhow::Result<()> {
    info!(log, "reconciling sshd listen addresses"; "techports" => ?TECHPORTS);

    // The set of addresses sshd is currently running with.
    let mut applied: Option<BTreeSet<TechportListenAddr>> = None;

    // The last known good config.
    let mut last_good = render_listen_conf(&BTreeSet::new());

    let mut interval = tokio::time::interval(RECONCILE_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        interval.tick().await;

        // Get the current set of techport addresses
        let desired = match current_tp_listen_addrs() {
            Ok(desired) => desired,
            Err(e) => {
                warn!(
                    log, "failed to read techport addresses";
                    InlineErrorChain::new(e.as_ref()),
                );
                continue;
            }
        };

        // Only apply changes when a delta exists
        if applied.as_ref() == Some(&desired) {
            continue;
        }

        let addrs: Vec<String> =
            desired.iter().map(|a| a.to_string()).collect();

        // Attempt to apply the updated ssh listening config.
        match apply(&desired, &mut last_good).await {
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

    fn ll(addr: &str, interface: &'static str) -> TechportListenAddr {
        TechportListenAddr::LinkLocal { addr: addr.parse().unwrap(), interface }
    }

    #[test]
    fn accepts_only_techport_interfaces() {
        let addr: Ipv6Addr = "fe80::aa40:25ff:fe04:392".parse().unwrap();
        assert_eq!(
            TechportListenAddr::new("techport0", addr),
            Some(ll("fe80::aa40:25ff:fe04:392", "techport0")),
        );
        assert_eq!(
            TechportListenAddr::new("techport1", addr),
            Some(ll("fe80::aa40:25ff:fe04:392", "techport1")),
        );
        for other in ["qsfp0", "techport10", "techport", "tfportint0_0", ""] {
            assert_eq!(TechportListenAddr::new(other, addr), None, "{other}");
        }
    }

    #[test]
    fn strips_logical_interface_suffix() {
        let addr: Ipv6Addr = "fdb1:1122:3344:5566::1".parse().unwrap();
        assert_eq!(
            TechportListenAddr::new("techport0:1", addr),
            Some(TechportListenAddr::Regular { addr }),
        );
        assert_eq!(TechportListenAddr::new("qsfp0:1", addr), None);
        assert_eq!(TechportListenAddr::new("techport10:1", addr), None);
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
            ll("fe80::1", "techport1"),
            ll("fe80::1", "techport0"),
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
                "ListenAddress fe80::1%techport0",
                "ListenAddress fe80::1%techport1",
                "ListenAddress fdb1:1122:3344:5566::1",
            ]
        );
    }
}
