// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Sled Diagnostics log collection.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    io::{BufRead, BufReader, Seek, Write},
    sync::LazyLock,
};

use anyhow::Context;
use camino::{Utf8Path, Utf8PathBuf};
use chrono::DateTime;
use chrono::Utc;
use fs_err::File;
use illumos_utils::zfs::{
    CreateSnapshotError, DestroySnapshotError, GetValueError,
    ListDatasetsError, Snapshot, Zfs,
};
use oxlog::LogFile;
use oxlog::SvcLogs;
use rand::{Rng, distr::Alphanumeric};
use regex::Regex;
use slog::Logger;
use slog_error_chain::InlineErrorChain;
use std::collections::{BTreeMap, btree_map};
use zip::{result::ZipError, write::FullFileOptions};

// The name of the snapshot created from the zone root filesystem.
//
// We will attach a unique sufix to ensure concurrently running tasks do not
// attempt to create or delete the same snapshots.
const SLED_DIAGNOSTICS_SNAPSHOT_PREFIX: &'static str = "sled-diagnostics-";

// An extra ZFS user property attached to all sled-diagnostic snapshots.
//
// This is used to ensure that we are not accidentally deleting ZFS objects that
// a user has created, but which happen to be named the same thing.
const SLED_DIAGNOSTICS_ZFS_PROPERTY_NAME: &'static str =
    "oxide:for-sled-diagnostics";
const SLED_DIAGNOSTICS_ZFS_PROPERTY_VALUE: &'static str = "true";

// The zstd compression level for logs collected into a zip.
const LOG_ZSTD_LEVEL: i32 = 3;

// The zip entry listing archived logs that were skipped because a copy with
// the same name was kept.
const SKIPPED_DUPLICATES_FILE: &str = "skipped-duplicates.txt";

const fn diagnostics_zfs_properties() -> &'static [(&'static str, &'static str)]
{
    &[(SLED_DIAGNOSTICS_ZFS_PROPERTY_NAME, SLED_DIAGNOSTICS_ZFS_PROPERTY_VALUE)]
}

#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("Failed to query oxlog: {0}")]
    OxLog(anyhow::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("ZFS dataset {0} is missing a mountpoint")]
    MissingMountpoint(String),

    #[error(transparent)]
    Snapshot(#[from] CreateSnapshotError),

    #[error(transparent)]
    ZfsDestroySnapshot(#[from] DestroySnapshotError),

    #[error(transparent)]
    ZfsGetValue(#[from] GetValueError),

    #[error(transparent)]
    ZfsListDatasets(#[from] ListDatasetsError),

    #[error(transparent)]
    Zip(#[from] ZipError),
}

/// A ZFS snapshot that is taken by the `sled-diagnostics` crate and handles
/// snapshot deletion on `destroy`
#[derive(Debug)]
struct DiagnosticsSnapshot {
    log: Logger,
    /// The ZFS snapshot.
    snapshot: Snapshot,
    /// The mountpoint on disk where this snapshot is mounted.
    snapshot_mountpoint: Utf8PathBuf,
    /// Whether or not this snapshot has been destroyed
    destroyed: bool,
}

impl DiagnosticsSnapshot {
    /// Create a snapshot for a ZFS filesystem
    async fn create(
        logger: &Logger,
        filesystem: &str,
    ) -> Result<Self, LogError> {
        let snap_name = format!(
            "{SLED_DIAGNOSTICS_SNAPSHOT_PREFIX}{}",
            rand::rng()
                .sample_iter(Alphanumeric)
                .take(12)
                .map(char::from)
                .collect::<String>()
        );

        Zfs::create_snapshot(
            filesystem,
            &snap_name,
            diagnostics_zfs_properties(),
        )
        .await?;

        let snapshot =
            Snapshot { filesystem: filesystem.to_string(), snap_name };

        debug!(
            logger,
            "created sled-diagnostics ZFS snapshot";
            "snapshot" => %snapshot
        );

        let snapshot_mountpoint =
            DiagnosticsSnapshot::determine_snapshot_mountpoint(
                logger, &snapshot,
            )?;

        Ok(Self {
            log: logger.clone(),
            snapshot,
            snapshot_mountpoint,
            destroyed: false,
        })
    }

    /// Return the full path to the snapshot directory within the filesystem.
    fn snapshot_mountpoint(&self) -> &Utf8PathBuf {
        // We are returning this cached value since a single
        // `DiagnosticsSnapshot` may be used to lookup multiple log files
        // residing within the same snapshot. There is certainly a TOCTOU issue
        // here that also exists when querying the non cached data as well,
        // however we don't expect the crypt/debug dataset or a zone's dataset
        // will get moved around at runtime. We are more likely to to encounter
        // a removed filesystem.
        //
        // TODO: figure out if a removed zone or disk causes us issues. The
        // drop method on the snapshot should just log an error and any log
        // collection will likely result in an IO error.
        &self.snapshot_mountpoint
    }

    // We are opting to use "/etc/mnttab" here rather than calling
    // `Snapshot::full_path` because there are some rough edges we need to work
    // around:
    // - When asking ZFS for the mountpoint on a "zoned" filesystem (aka
    //   delegated dataset) it will return the mountpoint relative to the zone's
    //   root file system.
    // - When asking ZFS for the mountpoint of the root filesystem it will
    //   return "legacy".
    // - An unmounted filesystem will return "none" as the mountpoint.
    fn determine_snapshot_mountpoint(
        logger: &Logger,
        snapshot: &Snapshot,
    ) -> Result<Utf8PathBuf, LogError> {
        let mnttab = BufReader::new(File::open("/etc/mnttab")?);
        let mut mountpoint = None;
        for line in mnttab.lines() {
            let line = line?;
            // "/etc/mnttab" is a read-only file maintained by the kernel that
            // tracks mounted filesystems on the current host. We could use
            // getmntent(3C) but libc currently doesn't have bindings for this,
            // so for now we are just going to parse the entries manually.
            //
            // The file is separated by TABs in the form of:
            // special   mount_point   fstype   options   time
            let mut split_line = line.split('\t');
            if let Some(special) = split_line.next() {
                if special == snapshot.filesystem {
                    if let Some(mp) = split_line.next() {
                        mountpoint = Some(mp.to_string());
                        trace!(
                            logger,
                            "found mountpoint {mp} for dataset {}",
                            snapshot.filesystem
                        )
                    }
                }
            }
        }

        mountpoint
            .ok_or(LogError::MissingMountpoint(snapshot.filesystem.clone()))
            .map(|mp| {
                Utf8PathBuf::from(mp)
                    .join(format!(".zfs/snapshot/{}", snapshot.snap_name))
            })
    }

    async fn destroy(&mut self) -> Result<(), LogError> {
        if !self.destroyed {
            Zfs::destroy_snapshot(
                &self.snapshot.filesystem,
                &self.snapshot.snap_name,
            )
            .await
            .inspect(|_| {
                debug!(
                    self.log,
                    "destroyed sled-diagnostics ZFS snapshot";
                    "snapshot" => %self.snapshot
                );
            })
            .inspect_err(|e| {
                error!(
                    self.log,
                    "failed to destroy sled-diagnostics ZFS snapshot";
                    "snapshot" => %self.snapshot,
                    e,
                );
            })?;
            self.destroyed = true;
        }
        Ok(())
    }
}

impl Drop for DiagnosticsSnapshot {
    fn drop(&mut self) {
        if !self.destroyed {
            error!(
                self.log,
                "Snapshot dropped without being destroyed";
                "filesystem" => self.snapshot.filesystem.clone(),
                "snap_name" => self.snapshot.snap_name.clone(),
            );
        }
    }
}

/// A utility type that keeps track of `DiagnosticsSnapshot`s keyed off of a
/// ZFS dataset name.
struct LogSnapshots {
    inner: HashMap<String, DiagnosticsSnapshot>,
}

impl LogSnapshots {
    fn new() -> Self {
        Self { inner: HashMap::new() }
    }

    /// For a given log file return the corresponding `DiagnosticsSnapshot` or
    /// create a new one if we have not yet created one for the underlying ZFS
    /// dataset backing this particular file.
    async fn get_or_create(
        &mut self,
        logger: &Logger,
        logfile: &Utf8Path,
    ) -> Result<&DiagnosticsSnapshot, LogError> {
        let dataset = Zfs::get_dataset_name(logfile.as_str()).await?;
        let snapshot = match self.inner.entry(dataset.clone()) {
            Entry::Occupied(occupied_entry) => occupied_entry.into_mut(),
            Entry::Vacant(vacant_entry) => vacant_entry.insert(
                DiagnosticsSnapshot::create(logger, dataset.as_str()).await?,
            ),
        };

        Ok(snapshot)
    }

    async fn destroy(&mut self) {
        for (_, mut snap) in self.inner.drain() {
            let _ = snap.destroy().await;
        }
    }
}

/// The type of log file we are operating on.
#[derive(PartialEq, Debug, Clone)]
enum LogType {
    /// Logs that are within the a zone's dataset.
    /// e.g.  `/pool/ext/<UUID>/crypt/zone/<ZONE_NAME>/root/var/log/svc/<LOGFILE>`
    Current,
    /// Logs that have been archived by sled-agent into a debug dataset.
    /// e.g.  `/pool/ext/<UUID>/crypt/debug/<ZONE_NAME>/<LOGFILE>`
    Archive,
    /// Logs that are within a delegated dataset.
    /// e.g.
    ///     dataset: `oxp_<UUID>/crypt/cockroachdb`
    ///     path: `/pool/ext/<UUID>/crypt/zone/<ZONE_NAME>/root/data/`
    Extra,
}

impl std::fmt::Display for LogType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogType::Current => write!(f, "current"),
            LogType::Archive => write!(f, "archive"),
            LogType::Extra => write!(f, "extra"),
        }
    }
}

/// A type managing sled diagnostics log collection snapshots and cleanup.
#[derive(Clone)]
pub struct LogsHandle {
    log: Logger,
}

impl LogsHandle {
    pub fn new(logger: Logger) -> Self {
        Self { log: logger }
    }

    /// Cleanup snapshots that may have been left around due to unknown
    /// circumstances such as a crash.
    ///
    /// NB: This is a best-effort attempt, any failure to list or delete
    /// snapshots will be logged.
    pub async fn cleanup_snapshots(&self) {
        let snapshot_list = match Zfs::list_snapshots().await {
            Ok(snapshots) => snapshots,
            Err(e) => {
                error!(
                    self.log,
                    "Failed to list ZFS snapshots when attempting to cleanup \
                    old sled-diagnostics snapshots"; e
                );

                return;
            }
        };

        let mut diagnostic_snapshots = Vec::new();
        for snap in snapshot_list {
            if !snap.snap_name.starts_with(SLED_DIAGNOSTICS_SNAPSHOT_PREFIX) {
                continue;
            }

            // Additionally check for the sled-diagnostics property.
            //
            // If we find a dataset that matches our names, but which _does not_
            // have such a property (or has in invalid property), we'll log it
            // but avoid deleting the snapshot.
            let name = snap.to_string();
            let value = match Zfs::get_values(
                &name,
                &[SLED_DIAGNOSTICS_ZFS_PROPERTY_NAME],
                Some(illumos_utils::zfs::PropertySource::Local),
            )
            .await
            {
                Ok([value]) => value,
                Err(e) => {
                    error!(
                        self.log,
                        "Found a ZFS snapshot with a name reserved for
                        sled diagnostics, but which does not have the \
                        sled-diagnostics-specific property. Bailing out, \
                        rather than risking deletion of user data";
                        "snap_name" => &name,
                        "property" => SLED_DIAGNOSTICS_ZFS_PROPERTY_VALUE,
                        InlineErrorChain::new(&e),
                    );
                    continue;
                }
            };

            if value != SLED_DIAGNOSTICS_ZFS_PROPERTY_VALUE {
                warn!(
                    self.log,
                    "Found a ZFS snapshot with a name reserved for sled \
                    diagnostics, with an unexpected property value. \
                    Bailing out, rather than risking deletion of user data.";
                    "snap_name" => &name,
                    "property" => SLED_DIAGNOSTICS_ZFS_PROPERTY_NAME,
                    "property_value" => value,
                );
                continue;
            }
            diagnostic_snapshots.push(snap);
        }

        for snapshot in diagnostic_snapshots {
            match Zfs::destroy_snapshot(
                &snapshot.filesystem,
                &snapshot.snap_name,
            )
            .await
            {
                Ok(_) => debug!(
                    self.log,
                    "destroyed pre-existing sled-diagnostics snapshot";
                    "snapshot" => %snapshot,
                ),
                Err(e) => error!(
                    self.log,
                    "failed to destroy pre-existing snapshot on cleanup";
                    "snapshot" => %snapshot,
                    e,
                ),
            }
        }
    }

    /// Get all of the zones on a sled containing logs.
    pub fn get_zones() -> Result<Vec<String>, LogError> {
        oxlog::Zones::load()
            .map(|z| z.zones.into_keys().collect())
            .map_err(|e| LogError::OxLog(e))
    }

    /// Returns where `path` (a log file or directory) is within a snapshot of
    /// its dataset, creating the snapshot if one doesn't yet exist.
    async fn path_in_snapshot(
        &self,
        log_snapshots: &mut LogSnapshots,
        path: &Utf8Path,
    ) -> Result<Utf8PathBuf, LogError> {
        let diagnostics_snapshot =
            log_snapshots.get_or_create(&self.log, path).await?;

        trace!(
            &self.log,
            "using diagnostics snapshot {} for {}",
            diagnostics_snapshot.snapshot,
            path;
        );

        // We need to reconstruct where the path will be based on the mount
        // point of the snapshot. We do this by figuring out what the common
        // prefix is between the two paths and then combining with the
        // ".zfs/snapshot/<SNAP_NAME>" field in the right spot.
        //
        // Example:
        // log file: "/pool/ext/110131b4-7bde-4866-b37e-bd9e3ebcbdf3/crypt/debug/oxz_switch/oxide-dendrite:default.log.1745518771"
        // mount point: "/pool/ext/110131b4-7bde-4866-b37e-bd9e3ebcbdf3/crypt/debug/.zfs/snapshot/snapname"
        //
        // path_in_snapshot: "/pool/ext/110131b4-7bde-4866-b37e-bd9e3ebcbdf3/crypt/debug/.zfs/snapshot/snapname/oxz_switch/oxide-dendrite:default.log.1745518771"

        let mut path_in_snapshot =
            diagnostics_snapshot.snapshot_mountpoint().clone();
        let prefix_len = path
            .iter()
            .zip(path_in_snapshot.iter())
            .take_while(|(a, b)| a == b)
            .count();
        path_in_snapshot.extend(path.iter().skip(prefix_len));

        Ok(path_in_snapshot)
    }

    /// Returns `paths` with each directory replaced by its location within a
    /// snapshot of its dataset, so that oxlog lists (and dates) a zone's
    /// logs exactly as they are in the snapshots they're collected from.
    ///
    /// Zone datasets are snapshotted before debug datasets. sled-agent's debug
    /// collector archives a file by copying it into a debug dataset and then
    /// removing it from the zone, so with this order, a file archived between
    /// the snapshots is found in both, rather than in neither.
    ///
    /// Directories that don't exist are left as they are, since there's
    /// nothing in them to snapshot.
    async fn snapshot_paths(
        &self,
        log_snapshots: &mut LogSnapshots,
        paths: oxlog::Paths,
    ) -> Result<oxlog::Paths, LogError> {
        let oxlog::Paths { primary, debug, extra } = paths;

        // Zone datasets first...
        let primary = self.dir_in_snapshot(log_snapshots, primary).await?;
        let mut extra_in_snapshot = Vec::with_capacity(extra.len());
        for (extra_dir, dir) in extra {
            extra_in_snapshot.push((
                extra_dir,
                self.dir_in_snapshot(log_snapshots, dir).await?,
            ));
        }

        // ...then debug datasets.
        let mut debug_in_snapshot = Vec::with_capacity(debug.len());
        for dir in debug {
            debug_in_snapshot
                .push(self.dir_in_snapshot(log_snapshots, dir).await?);
        }

        Ok(oxlog::Paths {
            primary,
            debug: debug_in_snapshot,
            extra: extra_in_snapshot,
        })
    }

    async fn dir_in_snapshot(
        &self,
        log_snapshots: &mut LogSnapshots,
        dir: Utf8PathBuf,
    ) -> Result<Utf8PathBuf, LogError> {
        if !dir.is_dir() {
            return Ok(dir);
        }
        self.path_in_snapshot(log_snapshots, &dir).await
    }

    /// Write a log file's contents, as listed within a snapshot (see
    /// [`Self::snapshot_paths`]), into the provided zip file based on its
    /// service.
    fn process_logs<W: Write + Seek>(
        &self,
        service: &str,
        zip: &mut zip::ZipWriter<W>,
        logfile: &LogFile,
        logtype: LogType,
    ) -> Result<(), LogError> {
        if logfile.path.is_file() {
            write_log_to_zip(
                &self.log,
                service,
                zip,
                logtype,
                &logfile.path,
                logfile.modified,
            )?;
        } else {
            error!(
                self.log,
                "found log file that is not a file, skipping over it \
                but this is likely a programming error";
                "logfile" => %logfile.path,
            );
        }

        Ok(())
    }

    /// For a given zone find all of its logs for all of its services and write
    /// them to a zip file.
    ///
    /// Files are filtered by `window` via oxlog's `date_range`, at file
    /// granularity: oxlog dates each file by its position among the other
    /// files of the same log (see oxlog's documentation on dating log
    /// files), and a file that may hold any content from within the window
    /// is included in full, so the output may contain data from outside the
    /// window. Rotated logs are additionally limited to `max_rotated` files
    /// when a count cap is supplied. Archived logs that share a name are
    /// collected once, and the copies that were skipped are listed in
    /// `skipped-duplicates.txt` at the root of the zip.
    ///
    /// Note that this log retrieval will automatically take and cleanup
    /// necessary zfs snapshots along the way. The logs are listed, dated, and
    /// read from those snapshots, so the files collected are exactly the
    /// files dated, even if logs rotate or are archived meanwhile.
    ///
    /// NOTE: Cancelling this function may result in leaked log snapshots,
    /// which will not be removed until "LogsHandle::cleanup_snapshots" is
    /// invoked.
    pub async fn get_zone_logs<W: Write + Seek>(
        &self,
        zone: &str,
        max_rotated: Option<usize>,
        window: LogTimeWindow,
        writer: &mut W,
    ) -> Result<(), LogError> {
        // We are opting to use oxlog to find logs rather than using a similar
        // pattern to zone bundles because the sled-diagnostics crate lives
        // outside of sled-agent itself. This means we don't have access to some
        // internal structures like a list of running zones. Instead we operate
        // on all of the log paths that oxlog is capable of discovering via the
        // filesystem directly.
        //
        // The time window is enforced by oxlog's `date_range` filter, so the
        // support bundle and the oxlog CLI share one set of semantics.
        let mut zones = oxlog::Zones::load().map_err(|e| LogError::OxLog(e))?;
        let filter = oxlog::Filter {
            current: true,
            archived: true,
            extra: true,
            // This will cause oxlog to call stat on each file resulting
            // in a sorted order.
            show_empty: false,
            date_range: window.to_date_range(),
        };

        let zip = zip::ZipWriter::new(writer);

        // Hold onto log snapshots so that they can be cleaned independent of
        // "result".
        //
        // NOTE: This isn't cancel safe - if we drop this future after creating
        // any number of logs, but before calling "log_snapshots.destroy()",
        // we'll leak snapshots.
        let mut log_snapshots = LogSnapshots::new();

        let result = async {
            let zone_logs = match zones.zones.remove(zone) {
                Some(paths) => {
                    let paths =
                        self.snapshot_paths(&mut log_snapshots, paths).await?;
                    oxlog::Zones {
                        zones: BTreeMap::from([(zone.to_string(), paths)]),
                    }
                    .zone_logs(zone, filter)
                }
                None => BTreeMap::new(),
            };
            self.get_zone_logs_inner(zone_logs, max_rotated, zip)
        }
        .await;

        log_snapshots.destroy().await;

        result
    }

    fn get_zone_logs_inner<W: Write + Seek>(
        &self,
        zone_logs: BTreeMap<String, SvcLogs>,
        max_rotated: Option<usize>,
        mut zip: zip::ZipWriter<W>,
    ) -> Result<(), LogError> {
        let mut skipped_duplicates = String::new();

        for (service, service_logs) in zone_logs {
            let SmfLogs { in_zone, archived } = SmfLogs::new(&service_logs);

            //  - Grab all of the service's SMF logs in the zone -

            // The live file, and any rotated files that have not yet been
            // archived. Each was dated and filtered by oxlog independently of
            // the others: when the live file holds nothing from the window,
            // its rotated files still may.
            for file in in_zone {
                self.process_logs(&service, &mut zip, file, LogType::Current)?;
            }

            //  - Grab all of the service's archived logs -

            // Debug datasets can hold copies of a log under the same name,
            // and the zip can hold only one. Keep the largest, based on the
            // guess that the other is a partial copy from an interrupted
            // archive.
            let mut by_name: BTreeMap<&str, &LogFile> = BTreeMap::new();
            for log in archived {
                let Some(name) = log.path.file_name() else {
                    warn!(
                        self.log,
                        "sled-diagnostics unable to determine filename for \
                        logfile";
                        "logfile" => %log.path,
                    );
                    continue;
                };
                let (skipped, kept) = match by_name.entry(name) {
                    btree_map::Entry::Vacant(entry) => {
                        entry.insert(log);
                        continue;
                    }
                    btree_map::Entry::Occupied(mut entry) => {
                        if log.size > entry.get().size {
                            (entry.insert(log), log)
                        } else {
                            (log, *entry.get())
                        }
                    }
                };
                warn!(
                    self.log,
                    "skipping archived log with the same name as another";
                    "logfile" => %skipped.path,
                    "kept" => %kept.path,
                );
                skipped_duplicates.push_str(&format!(
                    "skipped {} ({}), kept {} ({})\n",
                    skipped.path,
                    display_size(skipped),
                    kept.path,
                    display_size(kept),
                ));
            }
            let mut archived: Vec<&LogFile> = by_name.into_values().collect();

            // Since these logs can be spread out across multiple U.2 devices
            // we need to sort them by timestamp.
            archived.sort_by_key(|log| {
                log.path
                    .as_str()
                    .rsplit_once(".")
                    .and_then(|(_, date)| date.parse::<u64>().ok())
                    .unwrap_or(0)
            });

            // Apply the count cap only when the caller specified one. With a
            // time window and no count cap, take everything in the window.
            let mut to_process: Vec<&LogFile> =
                archived.into_iter().rev().collect();
            if let Some(n) = max_rotated {
                to_process.truncate(n);
            }
            for file in to_process {
                self.process_logs(&service, &mut zip, file, LogType::Archive)?;
            }

            //  - Grab all of the service's extra logs -

            // Attempt to parse and sort any extra logs we find for a service.
            let extra_logs = match service.as_str() {
                // cockroach embeds its rotation status in the name:
                // "cockroach-health.log" vs
                // "oach-health.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-01-31T21_43_26Z.011435.log"
                "cockroachdb" => sort_cockroach_extra_logs(&service_logs.extra),
                // fall back parser that matches "service.log",
                // "service.field.n.log", "service.log.1", or
                // "service.field.n.log.1"
                _ => sort_extra_logs(&self.log, &service_logs.extra),
            };
            for (_, logs) in extra_logs {
                // We always want the most current log being written to.
                if let Some(log) = logs.current {
                    self.process_logs(&service, &mut zip, log, LogType::Extra)?;
                }

                // Apply the optional count cap to rotated extras, mirroring
                // the archived-log handling above.
                let mut rotated: Vec<&LogFile> =
                    logs.rotated.iter().copied().rev().collect();
                if let Some(n) = max_rotated {
                    rotated.truncate(n);
                }
                for log in rotated {
                    self.process_logs(&service, &mut zip, log, LogType::Extra)?;
                }
            }
        }

        if !skipped_duplicates.is_empty() {
            zip.start_file(
                SKIPPED_DUPLICATES_FILE,
                FullFileOptions::default(),
            )?;
            zip.write_all(
                b"Archived logs skipped because a copy with the same name \
                was kept:\n",
            )?;
            zip.write_all(skipped_duplicates.as_bytes())?;
        }

        zip.finish()?;

        Ok(())
    }
}

fn display_size(log: &LogFile) -> String {
    match log.size {
        Some(size) => format!("{size} bytes"),
        None => "unknown size".to_string(),
    }
}

/// A service's SMF log files, as listed by oxlog, split by where they are
/// collected from.
struct SmfLogs<'a> {
    /// The live file and any rotated files still in the zone (e.g.,
    /// `oxide-mg-ddm:default.log.0`), collected as "current" logs.
    in_zone: Vec<&'a LogFile>,
    /// Files archived to a debug dataset.
    archived: Vec<&'a LogFile>,
}

impl<'a> SmfLogs<'a> {
    fn new(service_logs: &'a SvcLogs) -> Self {
        // Oxlog considers rotated SMF logs in `/<ZONE>/var/svc/log/` to be
        // "archived", alongside the ones that have made it to a debug
        // dataset.
        let (archived, rotated): (Vec<_>, Vec<_>) = service_logs
            .archived
            .iter()
            .partition(|log| log.path.as_str().contains("crypt/debug"));

        // Rotated files are named `<live file>.<N>`; skip anything else
        // that oxlog matched as an SMF log file.
        let is_rotated = |log: &&LogFile| {
            log.path
                .file_name()
                .and_then(|name| name.rsplit_once('.'))
                .is_some_and(|(name, n)| {
                    name.ends_with(".log")
                        && !n.is_empty()
                        && n.bytes().all(|b| b.is_ascii_digit())
                })
        };
        let in_zone = service_logs
            .current
            .iter()
            .chain(rotated.into_iter().filter(is_rotated))
            .collect();
        SmfLogs { in_zone, archived }
    }
}

/// Inclusive log-collection time window.
///
/// Bundles `start`/`end` into one type so callers can't accidentally swap
/// them at the call site: the two bounds have the same type and the same
/// `Option`-ness, and would otherwise be adjacent positional arguments.
/// `None` on either side means unbounded on that side.
#[derive(Clone, Copy, Debug, Default)]
pub struct LogTimeWindow {
    pub start: Option<DateTime<Utc>>,
    pub end: Option<DateTime<Utc>>,
}

impl LogTimeWindow {
    /// Converts to oxlog's `DateRange`, substituting timestamp extremes for
    /// unbounded sides. Returns `None` for a fully unbounded window so oxlog
    /// skips filtering entirely.
    ///
    /// Note the argument order: `DateRange::new` takes the upper bound
    /// (`before`) first.
    fn to_date_range(self) -> Option<oxlog::DateRange> {
        if self.start.is_none() && self.end.is_none() {
            return None;
        }
        let start =
            self.start.map(chrono_to_jiff).unwrap_or(jiff::Timestamp::MIN);
        let end = self.end.map(chrono_to_jiff).unwrap_or(jiff::Timestamp::MAX);
        Some(oxlog::DateRange::new(end, start))
    }
}

fn chrono_to_jiff(ts: DateTime<Utc>) -> jiff::Timestamp {
    jiff::Timestamp::try_from(std::time::SystemTime::from(ts)).unwrap_or_else(
        |_| {
            // Conversion fails only outside jiff's [-9999, 9999] year range;
            // saturate toward the end we fell off of.
            if ts.timestamp() < 0 {
                jiff::Timestamp::MIN
            } else {
                jiff::Timestamp::MAX
            }
        },
    )
}

fn write_log_to_zip<W: Write + Seek>(
    logger: &Logger,
    service: &str,
    zip: &mut zip::ZipWriter<W>,
    logtype: LogType,
    snapshot_logfile: &Utf8Path,
    mtime: Option<jiff::Timestamp>,
) -> Result<(), LogError> {
    let Some(log_name) = snapshot_logfile.file_name() else {
        warn!(
            logger,
            "sled-diagnostics unable to determine filename for logfile";
            "logfile" => %snapshot_logfile,
        );

        return Ok(());
    };

    let mut src = File::open(&snapshot_logfile)?;

    let zip_mtime = mtime
        .and_then(|ts| {
            let zoned = ts.in_tz("UTC").ok()?;
            zip::DateTime::try_from(zoned.datetime()).ok()
        })
        .unwrap_or_else(zip::DateTime::default);

    let zip_path = format!("{service}/{logtype}/{log_name}.zst");
    zip.start_file_from_path(
        zip_path,
        FullFileOptions::default()
            .last_modified_time(zip_mtime)
            .compression_method(zip::CompressionMethod::Stored)
            // NB: From the docs
            // If set to false and the file exceeds the
            // limit, an I/O error is thrown and the file is aborted. If set to
            // true, readers will require ZIP64 support and if the file does not
            // exceed the limit, 20 B are wasted.
            .large_file(true),
    )?;
    if let Err(e) = write_zstd(&mut src, zip) {
        // If we fail here the `ZipWriter` is an unknown state and we are forced
        // to bubble up an error.
        zip.abort_file()?;

        // We are only going to log this error and continue on in hopes that we
        // are able to grab as many logs as possible for debugging purposes.
        error!(
            logger,
            "Failed to write service log to zip file";
            "service" => %service,
            "log" => %snapshot_logfile,
            InlineErrorChain::new(e.as_ref())
        );
    };

    Ok(())
}

/// Compresses `src` into `dst` as a zstd file.
///
/// The frame records the size of `src`, so tools such as `zstd -l` can report
/// it, and a checksum, as the `zstd` CLI does by default.
fn write_zstd(src: &mut File, dst: &mut impl Write) -> anyhow::Result<()> {
    let mut encoder = zstd::Encoder::new(dst, LOG_ZSTD_LEVEL)
        .context("failed to create zstd encoder")?;
    encoder.include_checksum(true).context("failed to enable zstd checksum")?;
    // Logs are read from a snapshot, so their size cannot change while they
    // are compressed.
    let src_size =
        src.metadata().context("failed to read log file metadata")?.len();
    encoder
        .set_pledged_src_size(Some(src_size))
        .context("failed to set zstd pledged source size")?;
    std::io::copy(src, &mut encoder)
        .context("failed to copy log contents into zstd encoder")?;
    encoder.finish().context("failed to finish zstd frame")?;
    Ok(())
}

/// A log file that is found in oxlog's "extra" bucket of service logs.
#[derive(Debug, PartialEq)]
enum ExtraLogKind<'a> {
    /// The current log being written to e.g. service-a.log
    Current { name: &'a str, log: &'a LogFile },
    /// A log file that has been rotated e.g. service-a.log.4
    Rotated { name: &'a str, log: &'a LogFile },
}

#[derive(Debug, Default, PartialEq)]
struct ExtraLogs<'a> {
    current: Option<&'a LogFile>,
    rotated: Vec<&'a LogFile>,
}

fn sort_extra_logs<'a>(
    logger: &Logger,
    logs: &'a [LogFile],
) -> HashMap<&'a str, ExtraLogs<'a>> {
    let mut res = HashMap::new();

    for log in logs {
        if let Some(kind) = parse_extra_log(log) {
            match kind {
                ExtraLogKind::Current { name, log } => {
                    let entry: &mut ExtraLogs<'_> =
                        res.entry(name).or_default();
                    // We don't expect to stumble upon this unless there's a
                    // programmer error, in which case we should leave ourselves
                    // a record of it.
                    if let Some(old_path) = entry.current {
                        warn!(
                            logger,
                            "found multiple current log files for {name}";
                            "old" => %old_path.path,
                            "new" => %log.path,
                        );
                    }
                    entry.current = Some(&log);
                }
                ExtraLogKind::Rotated { name, log } => {
                    let entry = res.entry(name).or_default();
                    entry.rotated.push(&log);
                }
            }
        }
    }

    res
}

fn sort_cockroach_extra_logs(logs: &[LogFile]) -> HashMap<&str, ExtraLogs<'_>> {
    // Known logging paths for cockroachdb:
    // https://www.cockroachlabs.com/docs/stable/logging-overview#logging-destinations
    let cockroach_log_prefix = HashSet::from([
        "cockroach",
        "cockroach-health",
        "cockroach-kv-distribution",
        "cockroach-security",
        "cockroach-sql-audit",
        "cockroach-sql-auth",
        "cockroach-sql-exec",
        "cockroach-sql-slow",
        "cockroach-sql-schema",
        "cockroach-pebble",
        "cockroach-telemetry",
        // Not documented but found on our sleds
        "cockroach-stderr",
    ]);

    let mut interested: HashMap<&str, ExtraLogs<'_>> = HashMap::new();
    for log in logs {
        let Some(file_name) = log.path.file_name() else {
            continue;
        };

        // We grab the first part of a log file which is prefixed with the log
        // type so that we gauge our interest.
        // e.g. cockroach.oxzcockroachdb<ZONENAME>.root.2025-04-06T20_30_29Z.010615.log
        let Some((prefix, _)) = file_name.split_once(".") else {
            continue;
        };

        // Log files come in the form of:
        // - cockroach-health.log
        // - cockroach.oxzcockroachdbcf286aa9-fb2d-4285-a3cb-48eee3c1ebeb.root.2025-04-09T23_20_13Z.010615.log
        // We put these in two separate buckets as the first variant is the
        // current active log, while the latter is a log that has been rotated.
        if cockroach_log_prefix.contains(prefix) {
            let entry = interested.entry(prefix).or_default();

            if file_name == format!("{prefix}.log") {
                entry.current = Some(log);
            } else {
                entry.rotated.push(log);
            }
        }
    }

    interested
}

/// For a provided `LogFile` return an optional `ExtraLog` if it's in a well
/// formed  logging format consisting of any non whitespace character followed
/// by any number of none whitespace characters followed by a literal "." that
/// ends in a single ".log" or ".log.N" where N is a digit desginating log
/// rotation.
///
/// Examples:
/// - service-1.log
/// - service-1.log.4
/// - service-2.stderr.log
/// - service-2.stderr.log.2
fn parse_extra_log(logfile: &LogFile) -> Option<ExtraLogKind<'_>> {
    static RE: LazyLock<Regex> = LazyLock::new(|| {
        //Regex explanation:
        // ^                : start of the line
        // (?:([^.\s]+)     : at least one character that is not whitespace or a
        //                    "." (capturing: log name)
        // (?:\.[^.\s]+)*)  : a "." followed by at least one character that is
        //                    not whitespace or a "." 0 or more times
        //                    (non capturing)
        // \.log            : .log
        // (\.\d+)?         : an optional "." followed by one or more digits
        //                    (capturing: current | rotated)
        // $                : end of the line
        Regex::new(r"^(?:([^.\s]+)(?:\.[^.\s]+)*)\.log(\.\d+)?$").unwrap()
    });

    let Some(file_name) = logfile.path.file_name() else { return None };
    RE.captures(file_name).and_then(|c| {
        // The first capture group is not optional and is the log files name
        c.get(1).map(|name| {
            match c.get(2).is_some() {
                // Capture group 2 means that we have a logfile that
                // ends in a number e.g. "sled-agent.log.2"
                true => {
                    ExtraLogKind::Rotated { name: name.as_str(), log: logfile }
                }
                // Otherwise we have found the current log file
                false => {
                    ExtraLogKind::Current { name: name.as_str(), log: logfile }
                }
            }
        })
    })
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use std::io::Read;

    use camino::Utf8PathBuf;
    use omicron_test_utils::dev::TestTempDir;
    use omicron_test_utils::dev::test_setup_log;

    use super::*;

    #[test]
    fn test_log_time_window_to_date_range() {
        let ts = |secs| DateTime::<Utc>::from_timestamp(secs, 0).unwrap();
        // A file written at a single instant.
        let file_at_timestamp = |t: jiff::Timestamp| oxlog::LogFile {
            path: "/t.log".into(),
            size: None,
            modified: Some(t),
            age: Some(oxlog::LogAge { newest_write: t, oldest_write: Some(t) }),
        };
        let file_at = |secs| {
            file_at_timestamp(jiff::Timestamp::from_second(secs).unwrap())
        };

        // A fully unbounded window applies no filter at all.
        assert!(LogTimeWindow::default().to_date_range().is_none());

        // Both bounds set: inclusive on both ends. This also pins the
        // (before, after) argument order of DateRange::new, which positional
        // arguments would let us silently swap.
        let range = LogTimeWindow { start: Some(ts(100)), end: Some(ts(200)) }
            .to_date_range()
            .unwrap();
        assert!(file_at(100).in_date_range(&range));
        assert!(file_at(150).in_date_range(&range));
        assert!(file_at(200).in_date_range(&range));
        assert!(!file_at(99).in_date_range(&range));
        assert!(!file_at(201).in_date_range(&range));

        // One-sided windows leave the other side unbounded.
        let from = LogTimeWindow { start: Some(ts(100)), end: None }
            .to_date_range()
            .unwrap();
        assert!(file_at(1_000_000_000).in_date_range(&from));
        assert!(!file_at(99).in_date_range(&from));

        let until = LogTimeWindow { start: None, end: Some(ts(200)) }
            .to_date_range()
            .unwrap();
        assert!(file_at(0).in_date_range(&until));
        assert!(!file_at(201).in_date_range(&until));

        // Sub-second precision survives the chrono-to-jiff conversion: an
        // end bound of 200.5s includes a file modified at 200.4s and
        // excludes one modified at 200.6s.
        let subsec_end =
            DateTime::<Utc>::from_timestamp(200, 500_000_000).unwrap();
        let file_at_nanos = |secs, nanos| {
            file_at_timestamp(jiff::Timestamp::new(secs, nanos).unwrap())
        };
        let subsec = LogTimeWindow { start: None, end: Some(subsec_end) }
            .to_date_range()
            .unwrap();
        assert!(file_at_nanos(200, 400_000_000).in_date_range(&subsec));
        assert!(!file_at_nanos(200, 600_000_000).in_date_range(&subsec));

        // Bounds outside jiff's representable range saturate toward the end
        // they fell off of, rather than collapsing the window. chrono
        // timestamps extend hundreds of thousands of years past jiff's
        // year-9999 ceiling and year -9999 floor.
        let far_future =
            DateTime::<Utc>::from_timestamp(300_000_000_000, 0).unwrap();
        let far_past =
            DateTime::<Utc>::from_timestamp(-300_000_000_000, 0).unwrap();
        let saturated =
            LogTimeWindow { start: Some(far_past), end: Some(far_future) }
                .to_date_range()
                .unwrap();
        assert!(file_at(0).in_date_range(&saturated));
        assert!(file_at(1_000_000_000).in_date_range(&saturated));
    }

    #[test]
    fn test_sort_cockroach_extra_logs() {
        let logs: Vec<_> = [
            "cockroach-health.log",
            "cockroach-health.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-01-31T21_43_26Z.011435.log",
            "cockroach-health.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-02-01T01_51_53Z.011486.log",
            "cockroach-stderr.log",
            "cockroach-stderr.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2023-08-30T18_56_19Z.011950.log",
            "cockroach-stderr.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2023-08-31T02_59_24Z.010479.log",
            "cockroach.log",
            "cockroach.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-01-31T17_11_45Z.011435.log",
            "cockroach.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-02-01T01_51_51Z.011486.log",
            "bogus.log",
            "some/dir"
        ].into_iter().map(|l| {
            oxlog::LogFile { path: Utf8PathBuf::from(l), size: None, modified: None, age: None }
        }).collect();
        let logs_map: HashMap<_, _> =
            logs.iter().map(|l| (l.path.as_str(), l)).collect();

        let mut expected: HashMap<&str, ExtraLogs<'_>> = HashMap::new();

        // cockroach
        expected.entry("cockroach").or_default().current =
            Some(&logs_map["cockroach.log"]);
        expected.entry("cockroach").or_default().rotated.push(&logs_map["cockroach.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-01-31T17_11_45Z.011435.log"]);
        expected.entry("cockroach").or_default().rotated.push(&logs_map["cockroach.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-02-01T01_51_51Z.011486.log"]);

        // cockroach-health
        expected.entry("cockroach-health").or_default().current =
            Some(&logs_map["cockroach-health.log"]);
        expected.entry("cockroach-health").or_default().rotated.push(&logs_map["cockroach-health.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-01-31T21_43_26Z.011435.log"]);
        expected.entry("cockroach-health").or_default().rotated.push(&logs_map["cockroach-health.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2025-02-01T01_51_53Z.011486.log"]);

        // cockroach-stderr
        expected.entry("cockroach-stderr").or_default().current =
            Some(&logs_map["cockroach-stderr.log"]);
        expected.entry("cockroach-stderr").or_default().rotated.push(&logs_map["cockroach-stderr.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2023-08-30T18_56_19Z.011950.log"]);
        expected.entry("cockroach-stderr").or_default().rotated.push(&logs_map["cockroach-stderr.oxzcockroachdba3628a56-6f85-43b5-be50-71d8f0e04877.root.2023-08-31T02_59_24Z.010479.log"]);

        let extra = sort_cockroach_extra_logs(logs.as_slice());
        assert_eq!(
            extra, expected,
            "cockroachdb extra logs are properly sorted"
        );
    }

    #[test]
    fn test_smf_logs_split() {
        let log = |path: &str| oxlog::LogFile {
            path: path.into(),
            size: None,
            modified: None,
            age: None,
        };
        let zone = "/pool/ext/p/crypt/zone/oxz_switch/root/var/svc/log";
        let debug = "/pool/ext/p/crypt/debug/oxz_switch";
        let service_logs = SvcLogs {
            current: Some(log(&format!("{zone}/oxide-mg-ddm:default.log"))),
            archived: vec![
                log(&format!("{zone}/oxide-mg-ddm:default.log.0")),
                log(&format!("{zone}/oxide-mg-ddm:otther.log.1")),
                log(&format!("{zone}/oxide-mg-ddm:default.log.foo")),
                log(&format!("{debug}/oxide-mg-ddm:default.log.1790585101")),
            ],
            extra: vec![],
        };

        let SmfLogs { in_zone, archived } = SmfLogs::new(&service_logs);
        let names = |logs: Vec<&LogFile>| -> Vec<String> {
            logs.iter()
                .map(|l| l.path.file_name().unwrap().to_string())
                .collect()
        };
        assert_eq!(
            names(in_zone),
            vec![
                "oxide-mg-ddm:default.log",
                "oxide-mg-ddm:default.log.0",
                "oxide-mg-ddm:otther.log.1",
            ]
        );
        assert_eq!(
            names(archived),
            vec!["oxide-mg-ddm:default.log.1790585101"]
        );
    }

    // Regression test for omicron#11891.
    #[test]
    fn test_archived_logs_with_same_name() {
        let logctx = test_setup_log("test_archived_logs_with_same_name");
        let tempdir = TestTempDir::new(&logctx.log);

        let newer = "oxide-foo:default.log.1761000001";
        let older = "oxide-foo:default.log.1761000000";
        let archived = [
            ("a", newer, "partial"),
            ("b", newer, "the complete log"),
            ("a", older, "an older log"),
        ]
        .into_iter()
        .map(|(pool, name, contents)| {
            let dir = tempdir.path().join(pool).join("crypt/debug/oxz_foo");
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join(name);
            std::fs::write(&path, contents).unwrap();
            oxlog::LogFile {
                path,
                size: Some(contents.len() as u64),
                modified: None,
                age: None,
            }
        })
        .collect();
        let zone_logs = BTreeMap::from([(
            "foo".to_string(),
            SvcLogs { current: None, archived, extra: vec![] },
        )]);

        // The copies of the newer log count once towards the cap.
        let mut zipfile = std::io::Cursor::new(Vec::new());
        LogsHandle::new(logctx.log.clone())
            .get_zone_logs_inner(
                zone_logs,
                Some(2),
                zip::ZipWriter::new(&mut zipfile),
            )
            .unwrap();

        let mut archive = zip::ZipArchive::new(zipfile).unwrap();
        let mut entries: Vec<(String, String)> = (0..archive.len())
            .map(|i| {
                let mut entry = archive.by_index(i).unwrap();
                let name = entry.name().to_string();
                let contents = if name.ends_with(".zst") {
                    zstd::decode_all(entry).unwrap()
                } else {
                    let mut contents = Vec::new();
                    entry.read_to_end(&mut contents).unwrap();
                    contents
                };
                (name, String::from_utf8(contents).unwrap())
            })
            .collect();
        entries.sort();

        let debug_dir =
            |pool: &str| tempdir.path().join(pool).join("crypt/debug/oxz_foo");
        let skipped = debug_dir("a").join(newer);
        let kept = debug_dir("b").join(newer);
        assert_eq!(
            entries,
            [
                (format!("foo/archive/{older}.zst"), "an older log".into()),
                (format!("foo/archive/{newer}.zst"), "the complete log".into()),
                (
                    SKIPPED_DUPLICATES_FILE.to_string(),
                    format!(
                        "Archived logs skipped because a copy with the same \
                        name was kept:\n\
                        skipped {skipped} (7 bytes), kept {kept} (16 bytes)\n"
                    ),
                ),
            ]
        );

        tempdir.cleanup_successful();
        logctx.cleanup_successful();
    }
}

#[cfg(all(target_os = "illumos", test))]
mod illumos_tests {
    use std::io::Read;

    use super::*;

    use illumos_utils::zfs::ZFS;
    use omicron_common::disk::DatasetKind;
    use omicron_common::disk::DatasetName;
    use omicron_common::zpool_name::ZpoolName;
    use omicron_test_utils::dev::test_setup_log;
    use omicron_uuid_kinds::DatasetUuid;
    use omicron_uuid_kinds::ExternalZpoolUuid;
    use sled_agent_types::disk::DatasetConfig;
    use sled_agent_types::disk::SharedDatasetConfig;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use zfs_test_harness::ZfsTestHarness;
    use zip::ZipArchive;
    use zip::ZipWriter;

    /// Reads a log from the zip, checking that it is stored as a zstd file.
    fn read_zstd_entry<R: std::io::Read>(
        entry: zip::read::ZipFile<'_, R>,
    ) -> String {
        assert_eq!(
            entry.compression(),
            zip::CompressionMethod::Stored,
            "{} is stored without zip compression",
            entry.name(),
        );
        let mut contents = String::new();
        zstd::Decoder::new(entry)
            .unwrap()
            .read_to_string(&mut contents)
            .unwrap();
        contents
    }

    struct SingleU2StorageHarness {
        storage_test_harness: ZfsTestHarness,
        zpool_id: ExternalZpoolUuid,
    }

    impl SingleU2StorageHarness {
        async fn new(log: &Logger) -> Self {
            let mut harness = ZfsTestHarness::new(log.clone());
            harness.add_external_disks(1).await;
            let zpool_id = harness.all_external_zpool_ids().next().unwrap();
            Self { storage_test_harness: harness, zpool_id }
        }

        async fn configure_dataset(&self, kind: DatasetKind) -> Utf8PathBuf {
            let zpool_name = ZpoolName::External(self.zpool_id);
            let dataset_id = DatasetUuid::new_v4();
            let name = DatasetName::new(zpool_name, kind);
            let mountpoint =
                name.mountpoint(&self.storage_test_harness.mount_config().root);
            self.storage_test_harness
                .ensure_datasets([DatasetConfig {
                    id: dataset_id,
                    name: name.clone(),
                    inner: SharedDatasetConfig::default(),
                }])
                .await
                .unwrap();

            mountpoint
        }

        fn cleanup(mut self) {
            self.storage_test_harness.cleanup();
        }
    }

    // A custom zfs snapshot list that only shows us our view of the world for
    // a particular filesystem to prevent races from other concurrent tests.
    fn list_snapshots(filesystem: &str) -> Vec<Snapshot> {
        let mut command = std::process::Command::new(ZFS);
        let cmd = command.args(&[
            "list", "-H", "-o", "name", "-t", "snapshot", "-r", filesystem,
        ]);
        let output = cmd.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        stdout
            .trim()
            .lines()
            .map(|line| {
                let (filesystem, snap_name) = line.split_once('@').unwrap();
                Snapshot {
                    filesystem: filesystem.to_string(),
                    snap_name: snap_name.to_string(),
                }
            })
            .collect()
    }

    /// Find all sled-diagnostics created snapshots
    async fn get_sled_diagnostics_snapshots(filesystem: &str) -> Vec<Snapshot> {
        let mut snapshots = Vec::new();

        for snap in list_snapshots(filesystem).into_iter() {
            if !snap.snap_name.starts_with(SLED_DIAGNOSTICS_SNAPSHOT_PREFIX) {
                continue;
            }
            let name = snap.to_string();
            if Zfs::get_values(
                &name,
                &[SLED_DIAGNOSTICS_ZFS_PROPERTY_NAME],
                Some(illumos_utils::zfs::PropertySource::Local),
            )
            .await
            .unwrap()
                == [SLED_DIAGNOSTICS_ZFS_PROPERTY_VALUE]
            {
                snapshots.push(snap);
            };
        }

        snapshots
    }

    #[tokio::test]
    async fn log_snapshots_work() {
        let logctx = test_setup_log("log_snapshots_work");
        let log = &logctx.log;

        // Set up storage
        let harness = SingleU2StorageHarness::new(log).await;

        // Create a new zone dataset
        let mountpoint = harness
            .configure_dataset(DatasetKind::TransientZone {
                name: "oxz_switch".to_string(),
            })
            .await;
        let zfs_filesystem = &ZpoolName::External(harness.zpool_id).to_string();

        // Make sure an error in this block results in the correct drop ordering
        // for test cleanup
        {
            let mut log_snapshots = LogSnapshots::new();

            // Create a new snapshot
            log_snapshots.get_or_create(&log, &mountpoint).await.unwrap();
            let snapshots =
                get_sled_diagnostics_snapshots(zfs_filesystem).await;
            assert_eq!(snapshots.len(), 1, "single snapshot created");

            // Creating a second snapshot from the same dataset doesn't create a
            // new snapshot
            log_snapshots.get_or_create(&log, &mountpoint).await.unwrap();
            let snapshots =
                get_sled_diagnostics_snapshots(zfs_filesystem).await;
            assert_eq!(snapshots.len(), 1, "duplicate snapshots not taken");

            // Free all of the log_snapshots
            log_snapshots.destroy().await;

            let snapshots =
                get_sled_diagnostics_snapshots(zfs_filesystem).await;
            assert!(snapshots.is_empty(), "no snapshots left behind");

            // Simulate a crash leaving behind stale snapshots
            let mut log_snapshots = LogSnapshots::new();
            log_snapshots.get_or_create(&log, &mountpoint).await.unwrap();

            // Don't run the drop handler for any log_snapshots
            std::mem::forget(log_snapshots);

            let snapshots =
                get_sled_diagnostics_snapshots(zfs_filesystem).await;
            assert_eq!(snapshots.len(), 1, "single snapshot created");

            let handle = LogsHandle::new(log.clone());
            handle.cleanup_snapshots().await;

            let snapshots =
                get_sled_diagnostics_snapshots(zfs_filesystem).await;
            assert!(snapshots.is_empty(), "all stale snapshots cleaned up");
        }

        // Cleanup
        harness.cleanup();
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn collect_current_logs() {
        let logctx = test_setup_log("collect_current_logs");
        let log = &logctx.log;

        // Set up storage
        let harness = SingleU2StorageHarness::new(log).await;

        // Create a new zone dataset
        let mountpoint = harness
            .configure_dataset(DatasetKind::TransientZone {
                name: "oxz_switch".to_string(),
            })
            .await;

        let logfile_to_data = [
            ("oxide-mg-ddm:default.log", "very important log data"),
            ("oxide-mg-ddm:default.log.0", "life before death"),
            ("oxide-mg-ddm:default.log.1", "strength before weakness"),
            ("oxide-mg-ddm:default.log.2", "journey before destination"),
        ];

        // A rotated file of another instance of the service is collected
        // too, even without its live file.
        let logfile_to_data = [
            logfile_to_data[0],
            logfile_to_data[1],
            logfile_to_data[2],
            logfile_to_data[3],
            ("oxide-mg-ddm:otther.log.0", "some other file rotated"),
        ];

        let logfile_to_data_unwanted =
            [("oxide-mg-ddm:default.log.foo", "some other file")];

        let logdir = mountpoint.join("var/svc/log");
        fs_err::tokio::create_dir_all(&logdir).await.unwrap();

        // Populate some sample logs
        for (name, data) in logfile_to_data {
            let logfile = logdir.join(name);
            let mut logfile_handle =
                fs_err::tokio::File::create_new(&logfile).await.unwrap();
            logfile_handle.write_all(data.as_bytes()).await.unwrap();

            // 2025-10-15T00:00:00
            let mtime = std::time::SystemTime::UNIX_EPOCH
                + std::time::Duration::from_secs(1760486400);
            let std_file = logfile_handle.into_std().await.into_file();
            std_file.set_modified(mtime).unwrap();
        }

        // Populate some file with similar names that should be skipped over
        // upon collection
        for (name, data) in logfile_to_data_unwanted {
            let logfile = logdir.join(name);
            let mut logfile_handle =
                fs_err::tokio::File::create_new(&logfile).await.unwrap();
            logfile_handle.write_all(data.as_bytes()).await.unwrap();
        }

        // Make sure an error in this block results in the correct drop ordering
        // for test cleanup
        {
            let loghandle = LogsHandle::new(log.clone());
            let mut log_snapshots = LogSnapshots::new();

            let zipfile_path = mountpoint.join("test.zip");
            let zipfile = File::create_new(&zipfile_path).unwrap();
            let mut zip = ZipWriter::new(zipfile);
            // List the logs as get_zone_logs does: through oxlog, within a
            // snapshot.
            let zone_logs = list_in_snapshot(
                &loghandle,
                &mut log_snapshots,
                logdir.clone(),
            )
            .await;

            for file in SmfLogs::new(&zone_logs["mg-ddm"]).in_zone {
                loghandle
                    .process_logs("mg-ddm", &mut zip, file, LogType::Current)
                    .unwrap();
            }

            zip.finish().unwrap();

            let expected_zip_mtime =
                zip::DateTime::from_date_and_time(2025, 10, 15, 0, 0, 0)
                    .unwrap();

            // Confirm the zip has our file and data with the right mtime
            let mut archive =
                ZipArchive::new(File::open(zipfile_path).unwrap()).unwrap();
            for (name, data) in logfile_to_data {
                let file_in_zip = archive
                    .by_name(&format!("mg-ddm/current/{name}.zst"))
                    .unwrap();

                let mtime = file_in_zip.last_modified().unwrap();
                assert_eq!(mtime, expected_zip_mtime, "file mtime matches");

                let contents = read_zstd_entry(file_in_zip);
                assert_eq!(contents.as_str(), data, "log file data matches");
            }

            // Confirm the zip did not pick up the unwanted files
            for (name, _) in logfile_to_data_unwanted {
                let file_in_zip =
                    archive.by_name(&format!("mg-ddm/current/{name}.zst"));
                assert!(file_in_zip.is_err(), "file should not be in zip");
            }
            log_snapshots.destroy().await;
        }

        // Cleanup
        harness.cleanup();
        logctx.cleanup_successful();
    }

    /// Lists a zone's SMF logs in `logdir` as `get_zone_logs` does: through
    /// oxlog, within a snapshot.
    async fn list_in_snapshot(
        loghandle: &LogsHandle,
        log_snapshots: &mut LogSnapshots,
        logdir: Utf8PathBuf,
    ) -> BTreeMap<String, SvcLogs> {
        let paths = loghandle
            .snapshot_paths(
                log_snapshots,
                oxlog::Paths { primary: logdir, debug: vec![], extra: vec![] },
            )
            .await
            .unwrap();
        oxlog::Zones {
            zones: BTreeMap::from([("oxz_switch".to_string(), paths)]),
        }
        .zone_logs(
            "oxz_switch",
            oxlog::Filter {
                current: true,
                archived: true,
                extra: false,
                show_empty: false,
                date_range: None,
            },
        )
    }

    #[tokio::test]
    async fn log_collection_comes_from_snapshot() {
        let logctx = test_setup_log("log_collection_comes_from_snapshot");
        let log = &logctx.log;

        // Set up storage
        let harness = SingleU2StorageHarness::new(log).await;

        // Create a new zone dataset
        let mountpoint = harness
            .configure_dataset(DatasetKind::TransientZone {
                name: "oxz_switch".to_string(),
            })
            .await;

        let live = "oxide-mg-ddm:default.log";
        let rotated0 = "oxide-mg-ddm:default.log.0";
        let rotated1 = "oxide-mg-ddm:default.log.1";

        let logdir = mountpoint.join("var/svc/log");
        fs_err::tokio::create_dir_all(&logdir).await.unwrap();

        // Make sure an error in this block results in the correct drop ordering
        // for test cleanup
        {
            fs_err::tokio::write(logdir.join(live), "live data").await.unwrap();
            fs_err::tokio::write(logdir.join(rotated0), "rotated data")
                .await
                .unwrap();

            let loghandle = LogsHandle::new(log.clone());
            let mut log_snapshots = LogSnapshots::new();

            // Snapshot the logs...
            let zone_logs = list_in_snapshot(
                &loghandle,
                &mut log_snapshots,
                logdir.clone(),
            )
            .await;

            // ...then rotate them on disk, as logadm does: shift the rotated
            // file, copy the live file to a new one, and truncate it.
            fs_err::tokio::rename(logdir.join(rotated0), logdir.join(rotated1))
                .await
                .unwrap();
            fs_err::tokio::copy(logdir.join(live), logdir.join(rotated0))
                .await
                .unwrap();
            fs_err::tokio::write(logdir.join(live), "new live data")
                .await
                .unwrap();

            let zipfile_path = mountpoint.join("test.zip");
            let zipfile = File::create_new(&zipfile_path).unwrap();
            let mut zip = ZipWriter::new(zipfile);
            for file in SmfLogs::new(&zone_logs["mg-ddm"]).in_zone {
                loghandle
                    .process_logs("mg-ddm", &mut zip, file, LogType::Current)
                    .unwrap();
            }
            zip.finish().unwrap();

            // The zip holds the files as they were in the snapshot, under
            // their names in the snapshot: not the rotated files on disk.
            let mut archive =
                ZipArchive::new(File::open(zipfile_path).unwrap()).unwrap();
            for (name, data) in
                [(live, "live data"), (rotated0, "rotated data")]
            {
                let file_in_zip = archive
                    .by_name(&format!("mg-ddm/current/{name}.zst"))
                    .unwrap();
                let contents = read_zstd_entry(file_in_zip);
                assert_eq!(contents.as_str(), data, "{name} matches snapshot");
            }
            assert!(
                archive
                    .by_name(&format!("mg-ddm/current/{rotated1}.zst"))
                    .is_err(),
                "file rotated after the snapshot should not be in zip"
            );
            log_snapshots.destroy().await;
        }

        // Cleanup
        harness.cleanup();
        logctx.cleanup_successful();
    }

    #[tokio::test]
    async fn log_paths_found_correctly_in_snapshot() {
        let logctx = test_setup_log("log_collection_comes_from_snapshot");
        let log = &logctx.log;

        // Set up storage
        let harness = SingleU2StorageHarness::new(log).await;

        // Create a new zone dataset
        let mountpoint = harness.configure_dataset(DatasetKind::Debug).await;

        let dendrite_log = "oxide-dendrite:default.log.1745518771";
        let data = "very important log data";

        let logdir = mountpoint.join("oxz_switch");
        fs_err::tokio::create_dir_all(&logdir).await.unwrap();

        // Make sure an error in this block results in the correct drop ordering
        // for test cleanup
        {
            // Write the log data before we take a snapshot
            let logfile = logdir.join(dendrite_log);
            let mut logfile_handle =
                fs_err::tokio::File::create_new(&logfile).await.unwrap();
            logfile_handle.write_all(data.as_bytes()).await.unwrap();

            let mut log_snapshots = LogSnapshots::new();
            let loghandle = LogsHandle::new(log.clone());

            let snapshot_dendrite_log = loghandle
                .path_in_snapshot(&mut log_snapshots, &logfile)
                .await
                .unwrap();

            assert!(
                snapshot_dendrite_log.is_file(),
                "found log file in snapshot"
            );

            let mut snapshot_dendrite_log =
                tokio::fs::File::open(snapshot_dendrite_log).await.unwrap();

            let mut contents = String::new();
            snapshot_dendrite_log.read_to_string(&mut contents).await.unwrap();
            assert_eq!(contents.as_str(), data, "log file data matches");
            log_snapshots.destroy().await;
        }

        // Cleanup
        harness.cleanup();
        logctx.cleanup_successful();
    }

    #[test]
    fn test_extra_log_file_regex() {
        let current = [("foo.log", "foo"), ("foo.bar.baz.log", "foo")];
        for (log, name) in current {
            let logfile = LogFile {
                path: log.parse().unwrap(),
                size: None,
                modified: None,
                age: None,
            };
            let res = parse_extra_log(&logfile);
            assert_eq!(
                res.unwrap(),
                ExtraLogKind::Current { name, log: &logfile }
            );
        }

        let rotated = [("foo.log.1", "foo"), ("foo.bar.baz.log.1", "foo")];
        for (log, name) in rotated {
            let logfile = LogFile {
                path: log.parse().unwrap(),
                size: None,
                modified: None,
                age: None,
            };
            let res = parse_extra_log(&logfile);
            assert_eq!(
                res.unwrap(),
                ExtraLogKind::Rotated { name, log: &logfile }
            );
        }

        let invalid =
            ["foo bar.log.1", "some-cool-log", "log.foo.1", "log.foo"];
        for log in invalid {
            let logfile = LogFile {
                path: log.parse().unwrap(),
                size: None,
                modified: None,
                age: None,
            };
            let res = parse_extra_log(&logfile);
            assert!(res.is_none());
        }
    }
}
