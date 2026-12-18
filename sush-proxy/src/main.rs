// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Executable for the sush switch zone proxy.

use std::collections::BTreeSet;
use std::env::var_os;
use std::net::{SocketAddr, SocketAddrV6};
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use camino::Utf8PathBuf;
use clap::Parser;
use futures::StreamExt;
use nix::ifaddrs::getifaddrs;
use nix::net::if_::if_nametoindex;
use omicron_common::address::SUSH_PROXY_PORT;
use omicron_sush_proxy::{Config, Tls, run};
use signal_hook::consts::SIGUSR1;
use signal_hook_tokio::Signals;
use slog::{Drain, error, o};
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};
use tokio::{pin, select};

/// How often to look for addresses added to or removed from the
/// configured interfaces, such as by DHCPv6, and to retry addresses
/// that failed to bind.
const INTERFACE_SCAN_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Parser)]
#[clap(name = "sush-proxy", about = "sush switch zone proxy")]
struct Args {
    /// An address to listen on for sush clients. Under SMF, the
    /// addresses come from `config/address` instead.
    #[clap(long)]
    address: Vec<SocketAddr>,

    /// An interface to listen on for sush clients. Periodically probes
    /// the interface for IPv6 addresses, and reconciles that set with
    /// the current listeners. Under SMF, the interfaces come from
    /// `config/interface` instead.
    #[clap(long)]
    interface: Vec<String>,

    /// The address (expected to be on localhost) for MGS
    #[clap(long)]
    mgs_address: SocketAddrV6,

    /// How to authenticate to clients
    #[clap(long, value_enum)]
    tls: TlsArg,

    /// The TLS private key (PEM), for `--tls rot-vouched`
    #[clap(long, required_if_eq("tls", "rot-vouched"))]
    priv_key: Option<Utf8PathBuf>,

    /// The TLS certificate chain (PEM), for `--tls rot-vouched`
    #[clap(long, required_if_eq("tls", "rot-vouched"))]
    cert_chain: Option<Utf8PathBuf>,

    /// The baseboard (part:serial) of the sled hosting the proxy.
    /// This will be the default for requests that don't specify an
    /// explicit target.
    #[clap(long)]
    home: Option<String>,
}

/// How the proxy authenticates itself to clients.
#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum TlsArg {
    /// An RoT-vouched proxy identity, from a local key and chain
    RotVouched,
    /// None. For development images only
    Insecure,
}

fn main() -> anyhow::Result<()> {
    oxide_tokio_rt::run(run_proxy())
}

async fn run_proxy() -> anyhow::Result<()> {
    let mut signals =
        Signals::new([SIGUSR1]).context("registering for SIGUSR1")?;

    let decorator = slog_term::TermDecorator::new().build();
    let drain = slog_term::FullFormat::new(decorator).build().fuse();
    let drain = slog_async::Async::new(drain).build().fuse();
    let log = slog::Logger::root(drain, o!("component" => "sush-proxy"));
    let (drain, registration) = slog_dtrace::with_drain(log);
    let log = slog::Logger::root(drain.fuse(), o!());
    if let slog_dtrace::ProbeRegistration::Failed(err) = registration {
        anyhow::bail!("failed to register DTrace probes: {err}");
    }

    let Args {
        address,
        interface,
        mgs_address,
        tls,
        priv_key,
        cert_chain,
        home,
    } = Args::parse();
    let home = home
        .map(|home| {
            home.parse().map_err(|err| anyhow!("bad --home `{home}`: {err}"))
        })
        .transpose()?;
    let tls = match tls {
        TlsArg::RotVouched => Tls::RotVouched {
            priv_key: priv_key.unwrap(),
            cert_chain: cert_chain.unwrap(),
        },
        TlsArg::Insecure => Tls::Insecure,
    };
    let smf = var_os("SMF_FMRI").is_some();
    let mut listen = if smf {
        read_smf_config()?
    } else if address.is_empty() && interface.is_empty() {
        bail!("--address or --interface is required unless running under SMF");
    } else {
        ListenConfig { addresses: address, interfaces: interface }
    };
    let (tx_addresses, addresses) = watch::channel(listen.resolve()?);
    let proxy = run(&log, Config { addresses, mgs_address, tls, home });
    pin!(proxy);

    let mut scan = interval(INTERFACE_SCAN_INTERVAL);
    scan.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        select! {
            result = &mut proxy => return result.context("running the proxy"),
            Some(SIGUSR1) = signals.next(), if smf => {
                let config = match read_smf_config() {
                    Ok(config) => config,
                    Err(err) => {
                        error!(
                            log, "failed to reload listen addresses";
                            "error" => #%err,
                        );
                        continue;
                    }
                };
                let addresses = match config.resolve() {
                    Ok(addresses) => addresses,
                    Err(err) => {
                        error!(
                            log, "failed to list interface addresses";
                            "error" => #%err,
                        );
                        continue;
                    }
                };
                listen = config;
                tx_addresses.send_replace(addresses);
            }
            _ = scan.tick() => {
                match listen.resolve() {
                    Ok(addresses) => {
                        tx_addresses.send_replace(addresses);
                    }
                    Err(err) => error!(
                        log, "failed to list interface addresses";
                        "error" => #%err,
                    ),
                }
            }
        }
    }
}

/// Where to listen for sush clients.
struct ListenConfig {
    addresses: Vec<SocketAddr>,
    interfaces: Vec<String>,
}

impl ListenConfig {
    /// List the configured addresses and the current IPv6 addresses on
    /// the configured interfaces.
    fn resolve(&self) -> anyhow::Result<BTreeSet<SocketAddr>> {
        let mut addresses = BTreeSet::from_iter(self.addresses.iter().copied());
        addresses.extend(
            interface_addresses(&self.interfaces)
                .context("listing interface addresses")?,
        );
        Ok(addresses)
    }
}

/// List a listen address for each IPv6 address on `interfaces`.
fn interface_addresses(interfaces: &[String]) -> nix::Result<Vec<SocketAddr>> {
    let mut addresses = Vec::new();
    for ifaddr in getifaddrs()? {
        // Filter interfaces, collapsing logical interfaces like `techport0:N`.
        let name = ifaddr
            .interface_name
            .split_once(':')
            .map_or(ifaddr.interface_name.as_str(), |(name, _)| name);
        if !interfaces.iter().any(|interface| interface == name) {
            continue;
        }

        // IPv6 only.
        let Some(ip) = ifaddr
            .address
            .as_ref()
            .and_then(|address| address.as_sockaddr_in6())
            .map(|address| address.ip())
            .filter(|ip| !ip.is_unspecified())
        else {
            continue;
        };

        let scope_id =
            if ip.is_unicast_link_local() { if_nametoindex(name)? } else { 0 };
        addresses.push(SocketAddr::V6(SocketAddrV6::new(
            ip,
            SUSH_PROXY_PORT,
            0,
            scope_id,
        )));
    }
    Ok(addresses)
}

#[cfg(target_os = "illumos")]
fn read_smf_config() -> anyhow::Result<ListenConfig> {
    use illumos_utils::scf::ScfHandle;

    // Name of our config property group; must match our SMF manifest.xml.
    const CONFIG_PG: &str = "config";
    const PROP_ADDR: &str = "address";
    const PROP_INTERFACE: &str = "interface";

    let scf = ScfHandle::new()?;
    let instance = scf.self_instance()?;
    let snapshot = instance.running_snapshot()?;
    let config = snapshot.property_group(CONFIG_PG)?;
    let addresses = config
        .values_as_strings(PROP_ADDR)?
        .into_iter()
        .map(|addr| {
            addr.parse().with_context(|| {
                format!(
                    "failed to parse `{CONFIG_PG}/{PROP_ADDR}` ({addr:?}) \
                     as a socket address"
                )
            })
        })
        .collect::<anyhow::Result<_>>()?;
    let interfaces = config.values_as_strings(PROP_INTERFACE)?;
    Ok(ListenConfig { addresses, interfaces })
}

#[cfg(not(target_os = "illumos"))]
fn read_smf_config() -> anyhow::Result<ListenConfig> {
    Err(anyhow!("SMF configuration only available on illumos"))
}
