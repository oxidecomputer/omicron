// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Metrics produced by the sled-agent for collection by oximeter.

use illumos_utils::opte::Port;
use illumos_utils::opte::PortInfo;
use illumos_utils::running_zone::RunningZone;
use omicron_common::api::internal::nexus::ProducerEndpoint;
use omicron_common::api::internal::nexus::ProducerKind;
use omicron_common::api::internal::shared::SledIdentifiers;
use omicron_uuid_kinds::GenericUuid;
use oximeter_instruments::http::HttpService;
use oximeter_instruments::http::LatencyTracker;
use oximeter_instruments::kstat;
use oximeter_instruments::kstat::CollectionDetails;
use oximeter_instruments::kstat::Error as KstatError;
use oximeter_instruments::kstat::KstatSampler;
use oximeter_instruments::kstat::TargetId;
use oximeter_instruments::kstat::cpu::SledCpu;
use oximeter_instruments::kstat::cpu::SledCpuTarget;
use oximeter_instruments::kstat::link::SledDataLink;
use oximeter_instruments::kstat::link::SledDataLinkTarget;
use oximeter_instruments::kstat::opte_port::OptePort;
use oximeter_instruments::kstat::opte_port::OptePortTarget;
use oximeter_instruments::kstat::system::SledSystem;
use oximeter_instruments::kstat::system::SledSystemTarget;
use oximeter_instruments::kstat::zone::Zone;
use oximeter_instruments::kstat::zone::ZoneTarget;
use oximeter_instruments::zfs::usage::ZfsUsageProducer;
use oximeter_producer::LogConfig;
use oximeter_producer::Server as ProducerServer;
use sled_agent_types::inventory::NetworkInterfaceKind;
use slog::Logger;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use uuid::Uuid;

type TrackedLinks = HashMap<String, Target>;
type TrackedOptePorts = HashMap<String, TargetOptePort>;

/// The interval on which we ask `oximeter` to poll us for metric data.
const METRIC_COLLECTION_INTERVAL: Duration = Duration::from_secs(30);

/// The interval on which we sample link metrics.
//
// TODO(https://github.com/oxidecomputer/omicron/issues/5695)
// These should probably be sampled much more densely. We may want to wait for
// https://github.com/oxidecomputer/omicron/issues/740, which would handle
// pagination between the producer and collector, as sampling at < 1s for many
// links could lead to quite large requests. Or we can eat the memory cost for
// now.
const LINK_SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// The maximum number of samples retained for links.
const N_MAX_LINK_SAMPLES: usize = 512;

const CPU_SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// The maximum number of CPU usage samples.
fn n_max_cpu_samples() -> usize {
    // Enough for 10 collection intervals before dropping.
    kstat::cpu::max_cardinality()
        * samples_per_collection(CPU_SAMPLE_INTERVAL)
        * 10
}

const ZONE_SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// The maximum number of zone CPU usage samples.
fn n_max_zone_cpu_samples() -> usize {
    // Enough for 10 collection intervals before dropping.
    kstat::zone::max_cardinality()
        * samples_per_collection(ZONE_SAMPLE_INTERVAL)
        * 10
}

const SYSTEM_SAMPLE_INTERVAL: Duration = Duration::from_secs(60);

const N_MAX_SYSTEM_SAMPLES: usize = 10;

/// The interval after which we expire kstat-based collection of transient
/// links.
///
/// This applies to VNICs and OPTE ports. Physical links are never expired,
/// since we should never expect them to disappear. While we strive to get
/// notifications before these transient links are deleted, it's always possible
/// we miss that, and so the data collection fails. If that fails for more than
/// this interval, we stop attempting to collect its data.
const TRANSIENT_LINK_EXPIRATION_INTERVAL: Duration = Duration::from_secs(60);

/// The maximum Dropshot request size for the metrics server.
const METRIC_REQUEST_MAX_SIZE: usize = 10 * 1024 * 1024;

/// Size of the queue used to send messages to the metrics task.
const QUEUE_SIZE: usize = 64;

/// An error during sled-agent metric production.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Kstat-based metric failure")]
    Kstat(#[source] KstatError),

    #[error("Failed to start metric producer server")]
    ProducerServer(#[source] oximeter_producer::Error),

    #[error("Could not send request to metrics task")]
    SendFailed(#[source] TrySendError<Message>),
}

/// Messages sent to the sled-agent metrics collection task.
///
/// The sled-agent publish metrics to Oximeter, including statistics about
/// datalinks. This metrics task runs in the background, and code that creates
/// or deletes objects can notify this task to start / stop tracking statistics
/// for them.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(test, allow(dead_code))]
pub enum Message {
    /// Start tracking the named physical link.
    ///
    /// This is only used on startup, to track the underlays.
    TrackPhysical { zone_name: String, name: String },
    /// Start tracking sled-level stats (CPU, zones).
    ///
    /// This is only used on startup.
    TrackSledStats,
    /// Track the named VNIC.
    TrackVnic { zone_name: String, name: String },
    /// Stop tracking the named VNIC.
    UntrackVnic { name: String },
    /// Track the named OPTE port.
    TrackOptePort {
        port_name: String,
        interface_kind: String,
        interface_id: Uuid,
        parent_id: Uuid,
        zone_name: String,
    },
    /// Stop tracking the named OPTE port.
    UntrackOptePort { name: String },
    /// Notify the task that a sled has been synced with NTP.
    TimeSynced { sled_id: Uuid },
    // TODO-completeness: We will probably want to track other kinds of
    // statistics here too. For example, we could send messages when a zone is
    // created / destroyed to track zonestats; we might also want to support
    // passing an explicit `oximeter::Producer` type in, so that other code
    // could attach their own producers.
}

/// Helper to define kinds of tracked links.
struct LinkKind;

impl LinkKind {
    const PHYSICAL: &'static str = "physical";
    const VNIC: &'static str = "vnic";
    const OPTE: &'static str = "opte";
}

struct Target {
    id: TargetId,
    sled_datalink: SledDataLink,
}

struct TargetOptePort {
    id: TargetId,
    opte_port: OptePort,
}

fn get_collection_details(kind: &str) -> CollectionDetails {
    if is_transient_link(kind) {
        CollectionDetails::duration(
            LINK_SAMPLE_INTERVAL,
            TRANSIENT_LINK_EXPIRATION_INTERVAL,
            N_MAX_LINK_SAMPLES,
        )
    } else {
        CollectionDetails::never(LINK_SAMPLE_INTERVAL, N_MAX_LINK_SAMPLES)
    }
}

/// The main task used to collect and publish sled-agent metrics.
async fn metrics_task(
    sled_identifiers: SledIdentifiers,
    kstat_sampler: KstatSampler,
    server: ProducerServer,
    log: Logger,
    mut rx: mpsc::Receiver<Message>,
) {
    let mut tracked_links: TrackedLinks = HashMap::new();
    let mut tracked_opte_ports: TrackedOptePorts = HashMap::new();
    let mut tracked_zone: Option<Zone> = None;
    let mut tracked_sled_cpu: Option<SledCpu> = None;
    let mut tracked_sled_system: Option<SledSystem> = None;
    let mut sled_time_synced: bool = false;

    // Main polling loop, waiting for messages from other pieces of the code to
    // track various statistics.
    loop {
        let Some(message) = rx.recv().await else {
            error!(log, "channel closed, exiting");
            return;
        };
        trace!(log, "received message"; "message" => ?message);

        match message {
            Message::TrackPhysical { zone_name, name } => {
                let target = SledDataLinkTarget {
                    kind: LinkKind::PHYSICAL.into(),
                    link_name: name.into(),
                    rack_id: sled_identifiers.rack_id,
                    sled_id: sled_identifiers.sled_id,
                    sled_model: sled_identifiers.model.clone().into(),
                    sled_revision: sled_identifiers.revision,
                    sled_serial: sled_identifiers.serial.clone().into(),
                    zone_name: zone_name.into(),
                };
                let link = SledDataLink::new(target, sled_time_synced);
                add_datalink(&log, &mut tracked_links, &kstat_sampler, link)
                    .await;
            }
            Message::TrackSledStats => {
                add_zone(
                    &log,
                    &sled_identifiers,
                    &mut tracked_zone,
                    &kstat_sampler,
                    sled_time_synced,
                )
                .await;
                add_sled_cpu(
                    &log,
                    &sled_identifiers,
                    &mut tracked_sled_cpu,
                    &kstat_sampler,
                    sled_time_synced,
                )
                .await;
                add_sled_system(
                    &log,
                    &sled_identifiers,
                    &mut tracked_sled_system,
                    &kstat_sampler,
                    sled_time_synced,
                )
                .await;
            }
            Message::TrackVnic { zone_name, name } => {
                let target = SledDataLinkTarget {
                    kind: LinkKind::VNIC.into(),
                    link_name: name.into(),
                    rack_id: sled_identifiers.rack_id,
                    sled_id: sled_identifiers.sled_id,
                    sled_model: sled_identifiers.model.clone().into(),
                    sled_revision: sled_identifiers.revision,
                    sled_serial: sled_identifiers.serial.clone().into(),
                    zone_name: zone_name.into(),
                };
                let link = SledDataLink::new(target, sled_time_synced);
                add_datalink(&log, &mut tracked_links, &kstat_sampler, link)
                    .await;
            }
            Message::UntrackVnic { name } => {
                remove_datalink(&log, &mut tracked_links, &kstat_sampler, name)
                    .await
            }
            Message::TrackOptePort {
                zone_name,
                port_name,
                interface_id,
                interface_kind,
                parent_id,
            } => {
                let target = SledDataLinkTarget {
                    kind: LinkKind::OPTE.into(),
                    link_name: port_name.clone().into(),
                    rack_id: sled_identifiers.rack_id,
                    sled_id: sled_identifiers.sled_id,
                    sled_model: sled_identifiers.model.clone().into(),
                    sled_revision: sled_identifiers.revision,
                    sled_serial: sled_identifiers.serial.clone().into(),
                    zone_name: zone_name.clone().into(),
                };
                let link = SledDataLink::new(target, sled_time_synced);
                add_datalink(&log, &mut tracked_links, &kstat_sampler, link)
                    .await;
                let port_target = OptePortTarget {
                    port_name: port_name.into(),
                    interface_id,
                    interface_kind: interface_kind.into(),
                    parent_id,
                    zone_name: zone_name.into(),
                    rack_id: sled_identifiers.rack_id,
                    sled_id: sled_identifiers.sled_id,
                    sled_model: sled_identifiers.model.clone().into(),
                    sled_revision: sled_identifiers.revision,
                    sled_serial: sled_identifiers.serial.clone().into(),
                };
                let port = OptePort::new(port_target, sled_time_synced);
                add_opte_port(
                    &log,
                    &mut tracked_opte_ports,
                    &kstat_sampler,
                    port,
                )
                .await;
            }
            Message::UntrackOptePort { name } => {
                remove_datalink(
                    &log,
                    &mut tracked_links,
                    &kstat_sampler,
                    name.clone(),
                )
                .await;
                remove_opte_port(
                    &log,
                    &mut tracked_opte_ports,
                    &kstat_sampler,
                    name,
                )
                .await;
            }
            Message::TimeSynced { sled_id } => {
                assert!(
                    !sled_time_synced,
                    "This message should only be sent once (on first synchronization with NTP)"
                );
                if sled_id == sled_identifiers.sled_id {
                    sled_time_synced = true;
                    sync_sled_datalinks(
                        &log,
                        &mut tracked_links,
                        &kstat_sampler,
                    )
                    .await;
                    sync_sled_opte_ports(
                        &log,
                        &mut tracked_opte_ports,
                        &kstat_sampler,
                    )
                    .await;
                    sync_zone(&log, &mut tracked_zone, &kstat_sampler).await;
                    sync_sled_cpu(&log, &mut tracked_sled_cpu, &kstat_sampler)
                        .await;
                    sync_sled_system(
                        &log,
                        &mut tracked_sled_system,
                        &kstat_sampler,
                    )
                    .await;

                    let zfs_producer =
                        ZfsUsageProducer::new(log.clone(), &sled_identifiers);
                    server
                        .registry()
                        .register_producer(zfs_producer.clone())
                        .expect("actually infallible");
                }
            }
        }
    }
}

/// Stop tracking a link by name.
async fn remove_datalink(
    log: &Logger,
    tracked_links: &mut HashMap<String, Target>,
    kstat_sampler: &KstatSampler,
    name: String,
) {
    match tracked_links.remove(&name) {
        Some(target) => match kstat_sampler.remove_target(target.id).await {
            Ok(_) => {
                debug!(
                    log,
                    "removed VNIC from tracked links";
                    "link_name" => name,
                );
            }
            Err(err) => {
                error!(
                    log,
                    "failed to remove VNIC from kstat sampler, \
                     metrics may still be produced for it";
                    "link_name" => name,
                    "error" => ?err,
                );
            }
        },
        None => {
            debug!(
                log,
                "received message to delete VNIC, but \
                it is not in the list of tracked links";
                "link_name" => name,
            );
        }
    }
}

/// Start tracking a new link of the specified kind.
async fn add_datalink(
    log: &Logger,
    tracked_links: &mut HashMap<String, Target>,
    kstat_sampler: &KstatSampler,
    link: SledDataLink,
) {
    match tracked_links.entry(link.link_name().to_string()) {
        Entry::Vacant(entry) => {
            let details = get_collection_details(link.kind());
            let link_to_add = link.clone();
            match kstat_sampler.add_target(link_to_add, details).await {
                Ok(id) => {
                    debug!(
                        log,
                        "added new link to kstat sampler";
                        "link_name" => entry.key(),
                        "link_kind" => %link.kind(),
                        "zone_name" => %link.zone_name(),
                    );
                    entry.insert(Target { id, sled_datalink: link });
                }
                Err(err) => {
                    error!(
                        log,
                        "failed to add link to kstat sampler, \
                         no metrics will be collected for it";
                        "link_name" => entry.key(),
                        "link_kind" => %link.kind(),
                        "zone_name" => %link.zone_name(),
                        "error" => ?err,
                    );
                }
            }
        }
        Entry::Occupied(entry) => {
            debug!(
                log,
                "received message to track link, \
                but it is already being tracked";
                "link_name" => entry.key(),
            );
        }
    }
}

/// Update tracked links when a sled is synced.
async fn sync_sled_datalinks(
    log: &Logger,
    tracked_links: &mut TrackedLinks,
    kstat_sampler: &KstatSampler,
) {
    for (link_name, target) in tracked_links.iter_mut() {
        target.sled_datalink.time_synced = true;
        let details = get_collection_details(target.sled_datalink.kind());
        match kstat_sampler
            .update_target(target.sled_datalink.clone(), details)
            .await
        {
            Ok(_) => {
                debug!(
                    log,
                    "updated link already tracked by kstat sampler";
                    "link_name" => link_name,
                );
            }
            Err(err) => {
                error!(
                    log,
                    "failed to update link already tracked by kstat sampler";
                    "link_name" => link_name,
                    "error" => ?err,
                );
            }
        }
    }
}

/// Return true if this is considered a transient link, from the perspective of
/// its expiration behavior.
fn is_transient_link(kind: &str) -> bool {
    kind == LinkKind::VNIC || kind == LinkKind::OPTE
}

/// Start tracking a new OPTE port of the specified kind.
async fn add_opte_port(
    log: &Logger,
    tracked_ports: &mut HashMap<String, TargetOptePort>,
    kstat_sampler: &KstatSampler,
    port: OptePort,
) {
    match tracked_ports.entry(port.name().to_string()) {
        Entry::Vacant(entry) => {
            let details = CollectionDetails::duration(
                LINK_SAMPLE_INTERVAL,
                TRANSIENT_LINK_EXPIRATION_INTERVAL,
                N_MAX_LINK_SAMPLES,
            );
            let port_to_add = port.clone();
            match kstat_sampler.add_target(port_to_add, details).await {
                Ok(id) => {
                    debug!(
                        log,
                        "added new port to kstat sampler";
                        "port_name" => entry.key(),
                    );
                    entry.insert(TargetOptePort { id, opte_port: port });
                }
                Err(err) => {
                    error!(
                        log,
                        "failed to add port to kstat sampler, \
                         no metrics will be collected for it";
                        "port_name" => entry.key(),
                        "error" => ?err,
                    );
                }
            }
        }
        Entry::Occupied(entry) => {
            debug!(
                log,
                "received message to track port, \
                but it is already being tracked";
                "port_name" => entry.key(),
            );
        }
    }
}

/// Stop tracking a port by name.
async fn remove_opte_port(
    log: &Logger,
    tracked_ports: &mut HashMap<String, TargetOptePort>,
    kstat_sampler: &KstatSampler,
    name: String,
) {
    match tracked_ports.remove(&name) {
        Some(target) => match kstat_sampler.remove_target(target.id).await {
            Ok(_) => {
                debug!(
                    log,
                    "removed port from tracked ports";
                    "port_name" => name,
                );
            }
            Err(err) => {
                error!(
                    log,
                    "failed to remove port from kstat sampler, \
                     metrics may still be produced for it";
                    "port_name" => name,
                    "error" => ?err,
                );
            }
        },
        None => {
            debug!(
                log,
                "received message to delete port, but \
                it is not in the list of tracked ports";
                "port_name" => name,
            );
        }
    }
}

/// Update tracked ports when a sled is synced.
async fn sync_sled_opte_ports(
    log: &Logger,
    tracked_ports: &mut TrackedOptePorts,
    kstat_sampler: &KstatSampler,
) {
    for (port_name, target) in tracked_ports.iter_mut() {
        target.opte_port.time_synced = true;
        let details = CollectionDetails::duration(
            LINK_SAMPLE_INTERVAL,
            TRANSIENT_LINK_EXPIRATION_INTERVAL,
            N_MAX_LINK_SAMPLES,
        );
        match kstat_sampler
            .update_target(target.opte_port.clone(), details)
            .await
        {
            Ok(_) => {
                debug!(
                    log,
                    "updated port already tracked by kstat sampler";
                    "port_name" => port_name,
                );
            }
            Err(err) => {
                error!(
                    log,
                    "failed to update port already tracked by kstat sampler";
                    "port_name" => port_name,
                    "error" => ?err,
                );
            }
        }
    }
}

/// Start tracking zone metrics for the sled.
async fn add_zone(
    log: &Logger,
    sled_identifiers: &SledIdentifiers,
    tracked_zone: &mut Option<Zone>,
    kstat_sampler: &KstatSampler,
    time_synced: bool,
) {
    if tracked_zone.is_some() {
        debug!(log, "zone metrics already being tracked");
        return;
    }

    let target = ZoneTarget {
        rack_id: sled_identifiers.rack_id,
        sled_id: sled_identifiers.sled_id,
        sled_model: sled_identifiers.model.clone().into(),
        sled_revision: sled_identifiers.revision,
        sled_serial: sled_identifiers.serial.clone().into(),
    };
    let zone = Zone::new(target, time_synced);

    // We have one target per sled that samples all zones, so there's no
    // need to expire it.
    let details = CollectionDetails::never(
        ZONE_SAMPLE_INTERVAL,
        n_max_zone_cpu_samples(),
    );
    match kstat_sampler.add_target(zone.clone(), details).await {
        Ok(_id) => {
            debug!(log, "added zone metrics to kstat sampler");
            *tracked_zone = Some(zone);
        }
        Err(err) => {
            error!(
                log,
                "failed to add zone metrics to kstat sampler";
                "error" => ?err,
            );
        }
    }
}

/// Update zone tracking when the sled is synced with NTP.
async fn sync_zone(
    log: &Logger,
    tracked_zone: &mut Option<Zone>,
    kstat_sampler: &KstatSampler,
) {
    let Some(zone) = tracked_zone.as_mut() else {
        return;
    };

    zone.time_synced = true;
    let details = CollectionDetails::never(
        ZONE_SAMPLE_INTERVAL,
        n_max_zone_cpu_samples(),
    );
    match kstat_sampler.update_target(zone.clone(), details).await {
        Ok(_) => {
            debug!(log, "updated zone metrics after time sync");
        }
        Err(err) => {
            error!(
                log,
                "failed to update zone metrics after time sync";
                "error" => ?err,
            );
        }
    }
}

/// Start tracking sled CPU metrics for the sled.
async fn add_sled_cpu(
    log: &Logger,
    sled_identifiers: &SledIdentifiers,
    tracked_cpu: &mut Option<SledCpu>,
    kstat_sampler: &KstatSampler,
    time_synced: bool,
) {
    if tracked_cpu.is_some() {
        debug!(log, "CPU metrics already being tracked");
        return;
    }

    let target = SledCpuTarget {
        rack_id: sled_identifiers.rack_id,
        sled_id: sled_identifiers.sled_id,
        sled_model: sled_identifiers.model.clone().into(),
        sled_revision: sled_identifiers.revision,
        sled_serial: sled_identifiers.serial.clone().into(),
    };
    let cpu = SledCpu::new(target, time_synced);

    // We have one target per sled that samples all CPUs, so there's no
    // need to expire it.
    let details =
        CollectionDetails::never(CPU_SAMPLE_INTERVAL, n_max_cpu_samples());
    match kstat_sampler.add_target(cpu.clone(), details).await {
        Ok(_id) => {
            debug!(log, "added CPU metrics to kstat sampler");
            *tracked_cpu = Some(cpu);
        }
        Err(err) => {
            error!(
                log,
                "failed to add CPU metrics to kstat sampler";
                "error" => ?err,
            );
        }
    }
}

/// Update sled CPU tracking when the sled is synced with NTP.
async fn sync_sled_cpu(
    log: &Logger,
    tracked_cpu: &mut Option<SledCpu>,
    kstat_sampler: &KstatSampler,
) {
    let Some(cpu) = tracked_cpu.as_mut() else {
        return;
    };

    cpu.time_synced = true;
    let details =
        CollectionDetails::never(CPU_SAMPLE_INTERVAL, n_max_cpu_samples());
    match kstat_sampler.update_target(cpu.clone(), details).await {
        Ok(_) => {
            debug!(log, "updated sled CPU metrics after time sync");
        }
        Err(err) => {
            error!(
                log,
                "failed to update sled CPU metrics after time sync";
                "error" => ?err,
            );
        }
    }
}

async fn add_sled_system(
    log: &Logger,
    sled_identifiers: &SledIdentifiers,
    tracked_system: &mut Option<SledSystem>,
    kstat_sampler: &KstatSampler,
    time_synced: bool,
) {
    if tracked_system.is_some() {
        debug!(log, "system metrics already being tracked");
        return;
    }

    let target = SledSystemTarget {
        rack_id: sled_identifiers.rack_id,
        sled_id: sled_identifiers.sled_id,
        sled_model: sled_identifiers.model.clone().into(),
        sled_revision: sled_identifiers.revision,
        sled_serial: sled_identifiers.serial.clone().into(),
    };
    let system = SledSystem::new(target, time_synced);

    let details =
        CollectionDetails::never(SYSTEM_SAMPLE_INTERVAL, N_MAX_SYSTEM_SAMPLES);
    match kstat_sampler.add_target(system.clone(), details).await {
        Ok(_id) => {
            debug!(log, "added system metrics to kstat sampler");
            *tracked_system = Some(system);
        }
        Err(err) => {
            error!(
                log,
                "failed to add system metrics to kstat sampler";
                "error" => ?err,
            );
        }
    }
}

async fn sync_sled_system(
    log: &Logger,
    tracked_system: &mut Option<SledSystem>,
    kstat_sampler: &KstatSampler,
) {
    let Some(system) = tracked_system.as_mut() else {
        return;
    };

    system.time_synced = true;
    let details =
        CollectionDetails::never(SYSTEM_SAMPLE_INTERVAL, N_MAX_SYSTEM_SAMPLES);
    match kstat_sampler.update_target(system.clone(), details).await {
        Ok(_) => {
            debug!(log, "updated system metrics after time sync");
        }
        Err(err) => {
            error!(
                log,
                "failed to update system metrics after time sync";
                "error" => ?err,
            );
        }
    }
}

/// Manages sled-based metrics reported to Oximeter.
///
/// This object is used to sample kernel statistics and produce other Oximeter
/// metrics for the sled agent. It runs a small background task responsible for
/// actually generating / reporting samples. Users operate with it through the
/// `MetricsRequestQueue`.
#[derive(Debug)]
pub struct MetricsManager {
    /// Sender-side of a channel used to pass the background task messages.
    #[cfg_attr(test, allow(dead_code))]
    tx: mpsc::Sender<Message>,
    /// The background task itself.
    _task: tokio::task::JoinHandle<()>,
    /// HTTP request latency tracker.
    pub latencies: LatencyTracker,
}

impl MetricsManager {
    /// Construct a new metrics manager.
    pub fn new(
        log: &Logger,
        identifiers: SledIdentifiers,
        address: Ipv6Addr,
    ) -> Result<Self, Error> {
        let sampler = KstatSampler::new(log).map_err(Error::Kstat)?;
        let server = start_producer_server(&log, identifiers.sled_id, address)?;

        let http_target = HttpService {
            name: "sled-agent".into(),
            id: identifiers.sled_id.into_untyped_uuid(),
        };
        const LATENCY_START_POWER: u16 = 3;
        const LATENCY_END_POWER: u16 = 12;
        let http_tracker = LatencyTracker::with_log_linear_bins(
            http_target,
            LATENCY_START_POWER,
            LATENCY_END_POWER,
        )
        .unwrap();

        server
            .registry()
            .register_producer(sampler.clone())
            .expect("actually infallible");
        server
            .registry()
            .register_producer(http_tracker.clone())
            .expect("actually infallible");

        let (tx, rx) = mpsc::channel(QUEUE_SIZE);
        let task_log = log.new(o!("component" => "metrics-task"));
        let _task = tokio::task::spawn(metrics_task(
            identifiers,
            sampler,
            server,
            task_log,
            rx,
        ));
        Ok(Self { tx, _task, latencies: http_tracker })
    }

    /// Return a queue that can be used to send requests to the metrics task.
    pub fn request_queue(&self) -> MetricsRequestQueue {
        MetricsRequestQueue(self.tx.clone())
    }
}

/// A cheap handle used to send requests to the metrics task.
///
/// Note that all operations asking the metrics task to collect statistics are
/// non-blocking, and can fail if the task is currently unavailable (e.g.,
/// internal queue is full). It's up to the caller to retry the operations if
/// they really want to block until the request can be completed.
#[derive(Clone, Debug)]
pub struct MetricsRequestQueue(mpsc::Sender<Message>);

impl MetricsRequestQueue {
    #[cfg(test)]
    #[allow(dead_code)]
    /// Return both halves of the queue used to send messages to the collection
    /// task, for use in testing.
    pub(crate) fn for_test() -> (Self, mpsc::Receiver<Message>) {
        let (tx, rx) = mpsc::channel(QUEUE_SIZE);
        (Self(tx), rx)
    }

    /// Ask the task to start tracking the named physical datalink.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn track_physical(
        &self,
        zone_name: impl Into<String>,
        name: impl Into<String>,
    ) -> Result<(), Error> {
        self.0
            .try_send(Message::TrackPhysical {
                zone_name: zone_name.into(),
                name: name.into(),
            })
            .map_err(|e| Error::SendFailed(e))
    }

    /// Ask the task to start tracking sled-level stats (CPU, zones).
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn track_sled_stats(&self) -> Result<(), Error> {
        self.0
            .try_send(Message::TrackSledStats)
            .map_err(|e| Error::SendFailed(e))
    }

    /// Ask the task to start tracking the named VNIC.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn track_vnic(
        &self,
        zone_name: impl Into<String>,
        name: impl Into<String>,
    ) -> Result<(), Error> {
        self.0
            .try_send(Message::TrackVnic {
                zone_name: zone_name.into(),
                name: name.into(),
            })
            .map_err(|e| Error::SendFailed(e))
    }

    /// Ask the task to stop tracking the named VNIC.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn untrack_vnic(&self, name: impl Into<String>) -> Result<(), Error> {
        self.0
            .try_send(Message::UntrackVnic { name: name.into() })
            .map_err(|e| Error::SendFailed(e))
    }

    /// Ask the task to start tracking the named OPTE port.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn track_opte_port(
        &self,
        zone_name: impl Into<String>,
        port_info: &PortInfo,
    ) -> Result<(), Error> {
        let (parent_kind, parent_id) = match port_info.nic_kind {
            NetworkInterfaceKind::Instance { id } => ("instance", id),
            NetworkInterfaceKind::Service { id } => ("service", id),
            NetworkInterfaceKind::Probe { id } => ("probe", id),
        };
        self.0
            .try_send(Message::TrackOptePort {
                zone_name: zone_name.into(),
                port_name: port_info.name.to_string(),
                interface_id: port_info.nic_id,
                interface_kind: parent_kind.into(),
                parent_id,
            })
            .map_err(|e| Error::SendFailed(e))
    }

    /// Ask the task to stop tracking the named OPTE port.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn untrack_opte_port(&self, port: &Port) -> Result<(), Error> {
        self.0
            .try_send(Message::UntrackOptePort { name: port.name().into() })
            .map_err(|e| Error::SendFailed(e))
    }

    /// Track all datalinks in a zone.
    ///
    /// This will collect and track:
    ///
    /// - The bootstrap VNIC, if it exists.
    /// - The underlay control VNIC, which always exists.
    /// - Any OPTE ports, which only exist for those with external connectivity.
    ///
    /// If all operations are successful, return Ok(()). Otherwise, return all
    /// errors we encountered.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn track_zone_links(
        &self,
        running_zone: &RunningZone,
    ) -> Result<(), Vec<Error>> {
        let zone_name = running_zone.name();
        let mut errors = Vec::new();
        if let Err(e) =
            self.track_vnic(zone_name, running_zone.control_vnic_name())
        {
            errors.push(e);
        }
        if let Some(bootstrap_vnic) = running_zone.bootstrap_vnic_name() {
            if let Err(e) = self.track_vnic(zone_name, bootstrap_vnic) {
                errors.push(e);
            }
        }
        for port_info in running_zone.opte_port_info() {
            if let Err(e) = self.track_opte_port(zone_name, &port_info) {
                errors.push(e);
            }
        }
        if errors.is_empty() { Ok(()) } else { Err(errors) }
    }

    /// Stop tracking all datalinks in a zone.
    ///
    /// If all operations are successful, return Ok(()). Otherwise, return all
    /// errors we encountered.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn untrack_zone_links(
        &self,
        running_zone: &RunningZone,
    ) -> Result<(), Vec<Error>> {
        let mut errors = Vec::new();
        if let Err(e) = self.untrack_vnic(running_zone.control_vnic_name()) {
            errors.push(e);
        }
        if let Some(bootstrap_vnic) = running_zone.bootstrap_vnic_name() {
            if let Err(e) = self.untrack_vnic(bootstrap_vnic) {
                errors.push(e);
            }
        }
        for port in running_zone.opte_ports() {
            if let Err(e) = self.untrack_opte_port(port) {
                errors.push(e);
            }
        }
        if errors.is_empty() { Ok(()) } else { Err(errors) }
    }

    /// Notify the task that a sled's state has been synchronized with NTP.
    ///
    /// This is non-blocking, and returns an error if the task is currently
    /// unavailable.
    pub fn notify_time_synced_sled(&self, sled_id: Uuid) -> Result<(), Error> {
        self.0
            .try_send(Message::TimeSynced { sled_id })
            .map_err(|e| Error::SendFailed(e))
    }
}

/// Start a metric producer server.
fn start_producer_server(
    log: &Logger,
    sled_id: Uuid,
    sled_address: Ipv6Addr,
) -> Result<ProducerServer, Error> {
    let log = log.new(slog::o!("component" => "producer-server"));

    // Listen on any available socket, using our underlay address.
    let address = SocketAddr::new(sled_address.into(), 0);

    // Resolve Nexus via DNS.
    let registration_address = None;
    let config = oximeter_producer::Config {
        server_info: ProducerEndpoint {
            id: sled_id,
            kind: ProducerKind::SledAgent,
            address,
            interval: METRIC_COLLECTION_INTERVAL,
        },
        registration_address,
        default_request_body_max_bytes: METRIC_REQUEST_MAX_SIZE,
        log: LogConfig::Logger(log),
    };
    ProducerServer::start(&config).map_err(Error::ProducerServer)
}

// Compute the number of samples expected per collection interval,
// per-timeseries.
//
// # Panics
//
// This panics if the sample interval is more than 10k times smaller than the
// metric collection interval. That should be enough for anybody...
fn samples_per_collection(sample_interval: Duration) -> usize {
    let collection = METRIC_COLLECTION_INTERVAL.as_secs_f64();
    let sample = sample_interval.as_secs_f64();
    let ratio = (collection / sample).ceil();
    assert!(ratio > 0.0);
    assert!(
        ratio <= 10000.0,
        "Sample interval is too small to appropriately buffer"
    );
    ratio as usize
}

#[cfg(test)]
#[test]
fn test_samples_per_collection() {
    assert_eq!(samples_per_collection(CPU_SAMPLE_INTERVAL), 3);
    assert_eq!(samples_per_collection(ZONE_SAMPLE_INTERVAL), 3);
    assert_eq!(samples_per_collection(METRIC_COLLECTION_INTERVAL), 1);
    // Edge case, but if we're generating samples less often than each
    // collection interval, just pin that at 1.
    assert_eq!(samples_per_collection(METRIC_COLLECTION_INTERVAL * 2), 1);
}
