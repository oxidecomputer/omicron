// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Reconciler for configuration of `sshd` within a scrimlet's switch zone,
//! specific to how the `wicket` captive shell can be accessed.
//!
//! Unlike most reconcilers in this crate, `sshd`'s configuration is managed
//! via files on disk, not a dropshot server. This reconciler also does not
//! implement the [`crate::reconciler_task::Reconciler`] trait; it is not based
//! on the `SystemNetworkingConfig`, and must be usable _before_ the rack is
//! initialized.

use anyhow::bail;
use atomicwrites::AtomicFile;
use atomicwrites::OverwriteBehavior;
use camino::Utf8Path;
use camino::Utf8PathBuf;
use illumos_utils::running_zone::InstalledZone;
use omicron_generation_kinds::WicketSshAuthGeneration;
use scuffle::Scf;
use sled_agent_config_reconciler::WicketSshAuthReceiver;
use sled_agent_config_reconciler::WicketSshAuthReceiverError;
use sled_agent_types::inventory::WicketSshAuth;
use sled_agent_types::inventory::WicketSshAuthKind;
use sled_agent_types::inventory::WicketSshAuthStatus;
use slog::Logger;
use slog::error;
use slog::info;
use slog::warn;
use slog_error_chain::InlineErrorChain;
use std::convert::Infallible;
use std::fs::Permissions;
use std::io;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use swrite::SWrite;
use swrite::swrite;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio_util::task::AbortOnDropHandle;

use crate::SWITCH_ZONE_NAME;

// Paths to the files this reconciler writes into the switch zone root,
// _without_ leading `/`s so they can be joined against the zone root in the gz.
const WICKET_AUTHORIZED_KEYS_PATH: &str = "opt/oxide/wicket/authorized_keys";
const WICKET_SSHD_CONFIG_PATH: &str = "opt/oxide/wicket/wicket_sshd_config";
const SUPPORT_AUTHORIZED_KEYS_PATH: &str = "opt/oxide/support/authorized_keys";

/// Constants related to sshd and SMF.
pub mod sshd_smf {
    /// SMF service name for sshd.
    pub const SERVICE_NAME: &str = "network/ssh";

    /// SMF instance name for the only sshd.
    pub const INSTANCE_NAME: &str = "default";
}

// Default interval on which this reconciler will retry reconfiguring sshd, if
// it fails to do so.
const RECONFIGURE_RETRY_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum WicketSshAuthReconcilerError {
    #[error("current config not available")]
    WicketSshAuthReceiver(#[from] WicketSshAuthReceiverError),
    #[error("failed writing to {path}")]
    WriteFailed {
        path: Utf8PathBuf,
        #[source]
        err: io::Error,
    },
    #[error("response channel dropped before actor could respond")]
    ResponseChannelDropped,
    #[error("inner actor task died (this should be impossible outside tests)")]
    ActorTaskDied,
}

/// Reconciler to manage the configuration of `sshd` in the switch zone,
/// specifically for the `wicket` user.
///
/// This type interacts with the switch zone lifecycle managed by sled-agent
/// proper. The lifecycle management is very complex and has several known bugs
/// (e.g., see
/// <https://github.com/oxidecomputer/omicron/issues/11512#issuecomment-6222289558>).
/// This type attempts to integrate with that existing system without making
/// anything worse. The integration points are:
///
/// 1. After installing the switch zone but before booting it, sled-agent must
///    call [`WicketSshAuthReconciler::configure_switch_zone_before_boot()`],
///    and it must fail to start the switch zone if that method fails. A
///    successful return from that method ensures that `sshd` is configured
///    correctly when the switch zone starts (e.g., after a sled or rack cold
///    boot).
/// 2. After booting the zone, sled-agent must call
///    [`SwitchZoneBootedGuard::mark_zone_booted()`] on the guard returned by
///    `configure_switch_zone_before_boot()`. If sled-agent fails to boot the
///    zone, dropping the guard without calling `mark_zone_booted()` will result
///    in a call to [`WicketSshAuthReconciler::mark_zone_uninstalled()`], which
///    will stop the reconciler from attempting to run against a zone that
///    doesn't exist.
/// 3. While the switch zone is running, the inner actor task spawned by
///    [`WicketSshAuthReconciler::new()`] will watch for changes to the desired
///    wicket SSH auth config. When changes arrive, it will rewrite files inside
///    the switch zone and then send an SMF refresh to `sshd`. This happens
///    independently from the rest of sled-agent's switch zone management.
/// 4. When uninstalling the switch zone, sled-agent must call
///    [`WicketSshAuthReconciler::mark_zone_uninstalled()`]. This method is
///    infallible, and it notifies the inner actor task that there is no longer
///    a switch zone and that it should therefore go inert.
#[derive(Debug)]
pub struct WicketSshAuthReconciler {
    zone_lifecycle_tx: SwitchZoneLifecycleSender,
    status_rx: watch::Receiver<WicketSshAuthStatus>,
    log: Logger,
    // The reconciler actor task should live for the lifetime of sled-agent,
    // except in tests. We keep the task handle here and abort it if we're
    // dropped.
    _actor_task: AbortOnDropHandle<()>,
}

impl WicketSshAuthReconciler {
    pub fn new(
        wicket_auth_rx: WicketSshAuthReceiver,
        base_log: &Logger,
    ) -> Self {
        Self::new_impl(
            wicket_auth_rx,
            base_log,
            Arc::new(RealSshdRefresher),
            RECONFIGURE_RETRY_INTERVAL,
        )
    }

    // Private constructor that allows tests to specify a different way to
    // refresh sshd (e.g., not reliant on SMF) and a different retry interval.
    fn new_impl(
        wicket_auth_rx: WicketSshAuthReceiver,
        base_log: &Logger,
        refresh_sshd: Arc<dyn SshdRefresher>,
        reconfigure_retry_interval: Duration,
    ) -> Self {
        let log =
            base_log.new(slog::o!("component" => "WicketSshAuthReconciler"));
        let (actor, zone_lifecycle_tx, status_rx) = WicketSshAuthActor::new(
            wicket_auth_rx,
            refresh_sshd,
            reconfigure_retry_interval,
            log.clone(),
        );

        let actor_task = tokio::spawn({
            let log = log.clone();
            async move {
                match actor.run().await {
                    Ok(never) => match never {},
                    Err(err) => {
                        error!(
                            log,
                            "wicket ssh auth reconciler actor task exited! \
                             this should only happen in (unusual) tests!";
                            InlineErrorChain::new(&err),
                        );
                    }
                }
            }
        });

        Self {
            zone_lifecycle_tx,
            status_rx,
            log,
            _actor_task: AbortOnDropHandle::new(actor_task),
        }
    }

    /// Current status of wicket SSH auth reconciliation.
    pub fn status(&self) -> WicketSshAuthStatus {
        self.status_rx.borrow().clone()
    }

    /// Configure an installed-but-not-yet-booted switch zone.
    ///
    /// The caller _must_ call [`SwitchZoneBootedGuard::mark_zone_booted()`]
    /// once any subsequent setup is completed and the zone is booted. If the
    /// returned guard is dropped without doing so (e.g., because some part of
    /// the subsequent set failed), the guard will call
    /// [`WicketSshAuthReconciler::mark_zone_uninstalled()`] to avoid attempting
    /// to reconcile a not-booted zone.
    ///
    /// See the discussion on [`WicketSshAuthReconciler`].
    pub async fn configure_switch_zone_before_boot(
        &self,
        switch_zone: &InstalledZone,
    ) -> Result<SwitchZoneBootedGuard<'_>, WicketSshAuthReconcilerError> {
        self.configure_zone_root_before_boot(switch_zone.root().into()).await
    }

    async fn configure_zone_root_before_boot(
        &self,
        zone_root: Arc<Utf8Path>,
    ) -> Result<SwitchZoneBootedGuard<'_>, WicketSshAuthReconcilerError> {
        self.zone_lifecycle_tx
            .configure_switch_zone_before_boot(zone_root)
            .await?;
        Ok(SwitchZoneBootedGuard { booted: false, inner: self })
    }

    /// Notify the reconciler task that the switch zone has been uninstalled.
    ///
    /// See the discussion on [`WicketSshAuthReconciler`].
    pub fn mark_zone_uninstalled(&self) {
        self.zone_lifecycle_tx.mark_zone_uninstalled();
    }
}

#[derive(Debug)]
pub struct SwitchZoneBootedGuard<'a> {
    booted: bool,
    inner: &'a WicketSshAuthReconciler,
}

impl Drop for SwitchZoneBootedGuard<'_> {
    fn drop(&mut self) {
        if !self.booted {
            warn!(
                self.inner.log,
                "SwitchZoneBootedGuard dropped without being notified that \
                 switch zone booted; marking zone uninstalled"
            );
            self.inner.mark_zone_uninstalled();
        }
    }
}

impl SwitchZoneBootedGuard<'_> {
    /// Disarm this guard; must be called once the switch zone has booted.
    ///
    /// See [`WicketSshAuthReconciler::configure_switch_zone_before_boot()`].
    pub fn mark_zone_booted(mut self) {
        self.booted = true;
    }
}

fn write_wicket_authorized_keys(
    zone_root: &Utf8Path,
    wicket_ssh_auth: &WicketSshAuth,
    log: &Logger,
) -> Result<(), WicketSshAuthReconcilerError> {
    let path = zone_root.join(WICKET_AUTHORIZED_KEYS_PATH);
    let f = AtomicFile::new(&path, OverwriteBehavior::AllowOverwrite);

    info!(
        log, "writing wicket authorized_keys file";
        "path" => path.as_str(),
        "wicket_ssh_auth_gen" => wicket_ssh_auth.generation,
    );
    f.write(|f| {
        f.set_permissions(Permissions::from_mode(0o644))?;
        match &wicket_ssh_auth.kind {
            WicketSshAuthKind::Unauthenticated => {
                // do nothing - this will create an empty file
            }
            WicketSshAuthKind::PublicKeys {
                authorized_keys,
                allow_support_keys: _,
            } => {
                for key in authorized_keys {
                    writeln!(f, "{key}")?;
                }
            }
        }
        Ok(())
    })
    .map_err(|err| WicketSshAuthReconcilerError::WriteFailed {
        path,
        err: err.into(),
    })
}

fn write_wicket_sshd_config_snippet(
    zone_root: &Utf8Path,
    wicket_ssh_auth: &WicketSshAuth,
    log: &Logger,
) -> Result<(), WicketSshAuthReconcilerError> {
    let path = zone_root.join(WICKET_SSHD_CONFIG_PATH);
    let f = AtomicFile::new(&path, OverwriteBehavior::AllowOverwrite);

    info!(
        log, "writing wicket sshd_config snippet";
        "path" => path.as_str(),
        "wicket_ssh_auth_gen" => wicket_ssh_auth.generation,
    );
    f.write(|f| {
        f.set_permissions(Permissions::from_mode(0o644))?;
        match &wicket_ssh_auth.kind {
            WicketSshAuthKind::Unauthenticated => {
                writeln!(
                    f,
                    "# wicket ssh auth: generation {} (unauthenticated)\n\
                     # Allow `wicket` to log in without a password\n\
                     PermitEmptyPasswords yes\n\
                     PasswordAuthentication yes\n\
                     AuthenticationMethods none",
                    wicket_ssh_auth.generation,
                )
            }
            WicketSshAuthKind::PublicKeys {
                allow_support_keys,
                authorized_keys: _,
            } => {
                // Build up the `AuthorizedKeysFile` value; this is a
                // space-separated list of `authorized_keys` files.
                let mut auth_keys_file =
                    format!("/{WICKET_AUTHORIZED_KEYS_PATH}");
                if *allow_support_keys {
                    swrite!(auth_keys_file, " /{SUPPORT_AUTHORIZED_KEYS_PATH}");
                }

                writeln!(
                    f,
                    "# wicket ssh auth: generation {} (public key auth)\n\
                     # Require an authorized key to access `wicket`\n\
                     PubkeyAuthentication yes\n\
                     AuthenticationMethods publickey\n\
                     AuthorizedKeysFile {auth_keys_file}",
                    wicket_ssh_auth.generation,
                )
            }
        }
    })
    .map_err(|err| WicketSshAuthReconcilerError::WriteFailed {
        path,
        err: err.into(),
    })
}

/// Helper trait to allow unit tests to operate without needing to interact with
/// SMF. There is only one prod implementation of this trait
/// ([`RealSshdRefresher`]).
trait SshdRefresher: std::fmt::Debug + Send + Sync {
    fn refresh(&self) -> anyhow::Result<()>;
}

#[derive(Debug)]
struct RealSshdRefresher;

impl RealSshdRefresher {
    /// Given an [`Scf`] handle, perform a refresh of the sshd service.
    ///
    /// This is separate from this trait's `impl SshdRefresher` so that illumos
    /// unit tests can cover refreshing an sshd attached to a standalone SMF
    /// setup.
    fn refresh_via_scf_handle(scf: &Scf<'_>) -> anyhow::Result<()> {
        let scope = scf.scope_local()?;
        let Some(service) = scope.service(sshd_smf::SERVICE_NAME)? else {
            bail!(
                "no `{}` service present in switch zone",
                sshd_smf::SERVICE_NAME
            );
        };
        let Some(mut instance) = service.instance(sshd_smf::INSTANCE_NAME)?
        else {
            bail!(
                "no `{}` instance within {}",
                sshd_smf::INSTANCE_NAME,
                service.fmri()
            );
        };
        instance.smf_refresh()?;
        Ok(())
    }
}

impl SshdRefresher for RealSshdRefresher {
    fn refresh(&self) -> anyhow::Result<()> {
        let scf = Scf::connect_zone(SWITCH_ZONE_NAME)?;
        Self::refresh_via_scf_handle(&scf)
    }
}

#[derive(Debug)]
struct WicketSshAuthActor {
    wicket_auth_rx: WicketSshAuthReceiver,
    zone_lifecycle_rx: SwitchZoneLifecycleReceiver,
    status_tx: watch::Sender<WicketSshAuthStatus>,
    refresh_sshd: Arc<dyn SshdRefresher>,
    reconfigure_retry_interval: Duration,
    log: Logger,
}

impl WicketSshAuthActor {
    fn new(
        wicket_auth_rx: WicketSshAuthReceiver,
        refresh_sshd: Arc<dyn SshdRefresher>,
        reconfigure_retry_interval: Duration,
        log: Logger,
    ) -> (Self, SwitchZoneLifecycleSender, watch::Receiver<WicketSshAuthStatus>)
    {
        let (zone_lifecycle_tx, zone_lifecycle_rx) =
            SwitchZoneLifecycle::channel();
        let (status_tx, status_rx) =
            watch::channel(WicketSshAuthStatus::NoSwitchZone);
        (
            Self {
                wicket_auth_rx,
                zone_lifecycle_rx,
                status_tx,
                refresh_sshd,
                reconfigure_retry_interval,
                log,
            },
            zone_lifecycle_tx,
            status_rx,
        )
    }

    async fn run(mut self) -> Result<Infallible, watch::error::RecvError> {
        // We always start in the "no switch zone" state, so wait for the first
        // lifecycle event from sled agent. (This should either be "configure
        // the switch zone", if we're a scrimlet, or should block forever, if we
        // aren't.)
        let mut event = self.zone_lifecycle_rx.changed_value().await?;
        loop {
            event = match event {
                SwitchZoneLifecycle::ConfigureForBoot {
                    zone_root,
                    response,
                } => {
                    let result =
                        self.configure_for_boot(Arc::clone(&zone_root)).await;

                    // We need to do the following in this order:
                    //
                    // 1. Update our status watch channel based on `result`
                    // 2. Send `result` to our caller via `response`
                    // 3. If `result` was `Ok(_)`, go into `run_active()` until
                    //    we get another lifecycle event
                    //
                    // This is a little awkward, because we need to inspect
                    // `result` to do 1, then do 2, then do 3 conditionally on
                    // 1 (which we lost in doing 2, so as a part of 1 we also
                    // save off the `Ok(_)` result in `configured_gen`).

                    // 1. Update our status watch channel based on `result`
                    // (and save off the `Ok(_)` result, if it was successful)
                    let configured_gen = match result.as_ref() {
                        Ok(configured_gen) => {
                            self.status_tx.send_replace(
                                WicketSshAuthStatus::SwitchZone {
                                    effective_auth_gen: *configured_gen,
                                    last_error: None,
                                },
                            );
                            Some(*configured_gen)
                        }
                        Err(_) => {
                            self.status_tx.send_replace(
                                WicketSshAuthStatus::NoSwitchZone,
                            );
                            None
                        }
                    };

                    // 2. Send `result` to our caller via `response`
                    //
                    // We don't care if our caller has gone away (although it
                    // presumably shouldn't, since it's sled-agent!).
                    response.send(result.map(|_configured_gen| ())).ok();

                    // 3. If `result` was `Ok(_)`, go into `run_active()` until
                    //    we get another lifecycle event
                    match configured_gen {
                        Some(configured_gen) => {
                            // `configure_for_boot` succeeded; sled-agent will
                            // proceed with starting up the switch zone. Start
                            // trying to reconcile any incoming changes while
                            // it's up.
                            self.run_active(zone_root, configured_gen).await?
                        }
                        None => {
                            // `configure_for_boot` failed; put ourselves back
                            // in the inert state and wait for sled-agent to try
                            // again.
                            SwitchZoneLifecycle::Uninstalled
                        }
                    }
                }

                SwitchZoneLifecycle::Uninstalled => {
                    self.status_tx
                        .send_replace(WicketSshAuthStatus::NoSwitchZone);
                    self.zone_lifecycle_rx.changed_value().await?
                }
            };
        }
    }

    /// Reconcile an active switch zone, applying any changes to the wicket ssh
    /// auth. Returns if and when we receive a switch zone lifecycle event from
    /// sled-agent.
    async fn run_active(
        &mut self,
        zone_root: Arc<Utf8Path>,
        mut effective_auth_gen: WicketSshAuthGeneration,
    ) -> Result<SwitchZoneLifecycle, watch::error::RecvError> {
        let mut needs_retry = false;

        loop {
            // This `select!` should be free of cancellation and futurelock
            // issues: all arms wait for cancel-safe futures, and no body
            // contains an inner `.await` point.
            let wicket_ssh_auth = tokio::select! {
                // Prefer lifecycle events over reconfigure changes over retry
                // timeouts.
                biased;

                // Cancel-safe per the docs on changed_value().
                result = self.zone_lifecycle_rx.changed_value() => {
                    if let Ok(event) = result.as_ref() {
                        info!(
                            self.log,
                            "reconciler activating due to \
                             switch zone lifecycle event";
                            "event" => ?event,
                        );
                    }
                    return result;
                }

                // Cancel-safe per the docs on changed_value().
                result = self.wicket_auth_rx.changed_value() => {
                    match result {
                        Ok(wicket_ssh_auth) => {
                            info!(
                                self.log,
                                "reconciler activating due to \
                                 change in wicket_ssh_auth";
                                "wicket_ssh_auth_gen" =>
                                    wicket_ssh_auth.generation,
                            );
                            wicket_ssh_auth
                        }
                        Err(WicketSshAuthReceiverError::NoInternalDisks) => {
                            // The M.2s have gone away! We must have had them at
                            // some point (or we couldn't have successfully
                            // configured the zone initially); there's nothing
                            // we can do now in response to them going away. We
                            // have to leave the zone in whatever state it is
                            // until they come back.
                            warn!(
                                self.log,
                                "reconciler activated due to \
                                 change in wicket_ssh_auth, but \
                                 internal disks are no longer available!",
                            );

                            // Retrying won't help - we have to wait until we
                            // get another `changed_value()`.
                            needs_retry = false;

                            continue;
                        }
                        Err(WicketSshAuthReceiverError::RecvError(err)) => {
                            return Err(err);
                        }
                    }
                }

                // Inherently cancel-safe (it's just a sleep).
                () = tokio::time::sleep(self.reconfigure_retry_interval),
                    if needs_retry =>
                {
                    match self.wicket_auth_rx.current_and_update() {
                        Ok(wicket_ssh_auth) => {
                            info!(
                                self.log,
                                "reconciler activating to \
                                 retry after previous failure";
                                "wicket_ssh_auth_gen" =>
                                    wicket_ssh_auth.generation,
                            );
                            wicket_ssh_auth
                        }
                        Err(WicketSshAuthReceiverError::NoInternalDisks) => {
                            // This is even more unfortunate: we _had_ an auth
                            // we were trying to apply, but failed, and on our
                            // retry now our M.2s are gone. As above there isn't
                            // anything we can do until this changes: we can
                            // stop retrying, and will be woken by the
                            // `.changed_value()` arm if/when the M.2s come
                            // back.
                            warn!(
                                self.log,
                                "reconciler activated to \
                                 retry after previous failure, but \
                                 internal disks are no longer available!",
                            );

                            // As above, there's no need to retry if we see
                            // `NoInternalDisks`; we need to wait for a change.
                            needs_retry = false;

                            continue;
                        }
                        Err(WicketSshAuthReceiverError::RecvError(err)) => {
                            return Err(err);
                        }
                    }
                }
            };

            match self
                .reconfigure_running_zone(
                    Arc::clone(&zone_root),
                    wicket_ssh_auth,
                )
                .await
            {
                Ok(new_auth_gen) => {
                    effective_auth_gen = new_auth_gen;
                    needs_retry = false;

                    self.status_tx.send_replace(
                        WicketSshAuthStatus::SwitchZone {
                            effective_auth_gen,
                            last_error: None,
                        },
                    );
                }
                Err(err) => {
                    needs_retry = true;

                    self.status_tx.send_replace(
                        WicketSshAuthStatus::SwitchZone {
                            effective_auth_gen,
                            last_error: Some(err),
                        },
                    );
                }
            }
        }
    }

    async fn configure_for_boot(
        &mut self,
        zone_root: Arc<Utf8Path>,
    ) -> Result<WicketSshAuthGeneration, WicketSshAuthReconcilerError> {
        match self.wicket_auth_rx.current_and_update() {
            Ok(wicket_ssh_auth) => {
                let log = self.log.clone();
                let wicket_auth_gen = wicket_ssh_auth.generation;
                let result = tokio::task::spawn_blocking(move || {
                    // When setting up the zone, the order here doesn't
                    // matter: both writes must succeed to proceed.
                    write_wicket_authorized_keys(
                        &zone_root,
                        &wicket_ssh_auth,
                        &log,
                    )?;
                    write_wicket_sshd_config_snippet(
                        &zone_root,
                        &wicket_ssh_auth,
                        &log,
                    )?;
                    Ok(())
                })
                .await
                .expect("task did not panic");

                match result {
                    Ok(()) => {
                        info!(
                            self.log,
                            "configured initial switch zone";
                            "wicket_ssh_auth_gen" => wicket_auth_gen,
                        );
                        Ok(wicket_auth_gen)
                    }
                    Err(err) => {
                        warn!(
                            self.log,
                            "failed to configure initial switch zone";
                            "wicket_ssh_auth_gen" => wicket_auth_gen,
                            InlineErrorChain::new(&err),
                        );
                        Err(err)
                    }
                }
            }

            Err(err) => {
                warn!(
                    self.log,
                    "failed to configure initial switch zone";
                    InlineErrorChain::new(&err),
                );
                Err(WicketSshAuthReconcilerError::from(err))
            }
        }
    }

    async fn reconfigure_running_zone(
        &self,
        zone_root: Arc<Utf8Path>,
        wicket_ssh_auth: WicketSshAuth,
    ) -> Result<WicketSshAuthGeneration, String> {
        let wicket_auth_gen = wicket_ssh_auth.generation;

        let result: anyhow::Result<()> = {
            let log = self.log.clone();
            let sshd_refresher = Arc::clone(&self.refresh_sshd);
            tokio::task::spawn_blocking(move || {
                // The order of operations here is a little tricky, and we
                // attempt to gracefully handle partial success as best we can.
                // We have three possible changes we're trying to effect:
                //
                // 1. Unauthenticated -> Authenticated
                // 2. Authenticated -> Authenticated with different keys
                // 3. Authenticated -> Unauthenticated
                //
                // and three (individually atomic, but not collectively)
                // operations to perform:
                //
                // * Write a new authorized_keys file
                // * Write a new sshd_config snippet
                // * Send an SMF refresh to sshd (must always come after writing
                //   the new sshd_config snippet, but can come before or after
                //   writing a new authorized_keys file)
                //
                // In state transitions 1 and 2, we should write
                // `authorized_keys` first. If we fail a subsequent step, then
                // our results are either:
                //
                // 1. We still allow unauthenticated access
                // 2. We've partially applied the new setting: at least the
                //    explicit `authorized_keys` file reflects the new desired
                //    state (even if we haven't successfully changed whether
                //    support keys are included)
                //
                // In state transition 3, the `authorized_keys` file we're going
                // to write is _empty_, so we should do that _after_ changing
                // the effective config of the running service. Writing an empty
                // `authorized_keys` first will lock *everyone* out of wicket
                // if we fail to write the new config or fail to send the SMF
                // refresh.
                match &wicket_ssh_auth.kind {
                    WicketSshAuthKind::Unauthenticated => {
                        // write and apply new config first, then clear
                        // authorized_keys
                        write_wicket_sshd_config_snippet(
                            &zone_root,
                            &wicket_ssh_auth,
                            &log,
                        )?;
                        sshd_refresher.refresh()?;
                        write_wicket_authorized_keys(
                            &zone_root,
                            &wicket_ssh_auth,
                            &log,
                        )?;
                    }
                    WicketSshAuthKind::PublicKeys { .. } => {
                        // write authorized_keys first, then write and apply new
                        // config
                        write_wicket_authorized_keys(
                            &zone_root,
                            &wicket_ssh_auth,
                            &log,
                        )?;
                        write_wicket_sshd_config_snippet(
                            &zone_root,
                            &wicket_ssh_auth,
                            &log,
                        )?;
                        sshd_refresher.refresh()?;
                    }
                }
                Ok(())
            })
            .await
            .expect("task did not panic")
        };

        match result {
            Ok(()) => {
                // TODO-correctness Technically at this point, we only know
                // we've successfully written the new config and sent an SMF
                // refresh to sshd. It's possible it hasn't picked up the new
                // config yet - should we try to account for that (presumably by
                // polling sshd's state somehow before returning?). For now we
                // don't, and assume that a successful refresh is sufficient.
                //
                // Additionally, using `refresh()` as we are means any existing
                // wicket sessions won't be killed; we assume that's also
                // acceptable. (If it's not, I think we'd need to do something
                // more invasive to explicitly kill open sessions; I don't
                // think a `.restart()` would do it either.)
                info!(
                    self.log,
                    "successfully refreshed sshd config in running switch zone";
                    "wicket_ssh_auth_gen" => wicket_auth_gen,
                );
                Ok(wicket_auth_gen)
            }
            Err(err) => {
                let err = InlineErrorChain::new(&*err);
                warn!(
                    self.log,
                    "failed to update ssh config in running zone";
                    "wicket_ssh_auth_gen" => wicket_auth_gen,
                    &err,
                );
                Err(err.to_string())
            }
        }
    }
}

/// This is a separate module to enforce separation between the main reconciler
/// and some of the gnarly details of [`SwitchZoneLifecycle`]'s implementation.
mod switch_zone_lifecycle {
    use super::*;

    /// Variants describe the two lifecycle events we receive from sled-agent.
    ///
    /// See the discussion on [`WicketSshAuthReconciler`].
    #[derive(Debug)]
    pub(super) enum SwitchZoneLifecycle {
        ConfigureForBoot {
            zone_root: Arc<Utf8Path>,
            response: oneshot::Sender<Result<(), WicketSshAuthReconcilerError>>,
        },
        Uninstalled,
    }

    impl SwitchZoneLifecycle {
        /// Construct a new watch channel pair for communication between
        /// [`WicketSshAuthReconciler`] and [`WicketSshAuthActor`].
        ///
        /// This uses a watch channel so that zone uninstalls can be infallible.
        /// (Our actor should not be able to tell sled-agent it can't uninstall
        /// the switch zone!) This does make the
        /// [`SwitchZoneLifecycle::ConfigureForBoot`] variant a little tricky;
        /// see the discussion inside
        /// [`SwitchZoneLifecycleReceiver::changed_value()`].
        pub(super) fn channel()
        -> (SwitchZoneLifecycleSender, SwitchZoneLifecycleReceiver) {
            let (tx, rx) =
                watch::channel(SwitchZoneLifecycleInner::Uninstalled);
            (SwitchZoneLifecycleSender(tx), SwitchZoneLifecycleReceiver(rx))
        }
    }

    #[derive(Debug)]
    enum SwitchZoneLifecycleInner {
        ConfigureForBoot {
            zone_root: Arc<Utf8Path>,
            /// This is a very spicy type. We're using a watch channel as a
            /// quasi-mpsc channel, but without any queuing: sled-agent never
            /// tries to configure multiple switch zones concurrently. When
            /// sled-agent wants to configure the switch zone, we'll insert a
            /// oneshot response (behind a mutex, because the receiver only has
            /// read-only access), send this request to [`WicketSshAuthActor`],
            /// then wait for a response on this channel. See the discussion
            /// inside [`SwitchZoneLifecycleReceiver`] for more details.
            response: Mutex<
                Option<
                    oneshot::Sender<Result<(), WicketSshAuthReconcilerError>>,
                >,
            >,
        },
        Uninstalled,
    }

    #[derive(Debug)]
    pub(super) struct SwitchZoneLifecycleSender(
        watch::Sender<SwitchZoneLifecycleInner>,
    );

    impl SwitchZoneLifecycleSender {
        pub(super) async fn configure_switch_zone_before_boot(
            &self,
            zone_root: Arc<Utf8Path>,
        ) -> Result<(), WicketSshAuthReconcilerError> {
            let (tx, rx) = oneshot::channel();
            self.0.send_modify(|inner| {
                *inner = SwitchZoneLifecycleInner::ConfigureForBoot {
                    zone_root,
                    response: Mutex::new(Some(tx)),
                };
            });

            tokio::select! {
                result = rx => match result {
                    Ok(result) => result,
                    Err(_) => {
                        // This shouldn't happen: either the actor task took the
                        // response channel out of the `ConfigureForBoot` but
                        // dropped it without responding (a bug in the actor),
                        // or we had two concurrent
                        // `configure_switch_zone_before_boot()` calls, and the
                        // second caused the first response channel to be
                        // dropped before the actor could take it (a bug in the
                        // switch zone lifecycle). In either case, return an
                        // error here instead of unwrapping.
                        Err(WicketSshAuthReconcilerError::ResponseChannelDropped)
                    }
                },

                () = self.0.closed() => {
                    // This shouldn't happen either: the actor task has exited
                    // and is no longer holding the receiving half of this
                    // channel, which means it will never send us a response.
                    Err(WicketSshAuthReconcilerError::ActorTaskDied)
                }
            }
        }

        pub(super) fn mark_zone_uninstalled(&self) {
            self.0.send_modify(|inner| {
                *inner = SwitchZoneLifecycleInner::Uninstalled;
            });
        }
    }

    #[derive(Debug)]
    pub(super) struct SwitchZoneLifecycleReceiver(
        watch::Receiver<SwitchZoneLifecycleInner>,
    );

    impl SwitchZoneLifecycleReceiver {
        /// Wait for a new value to be received by this watch channel.
        ///
        /// Cancel-safe: the only `.await` point is a call to
        /// [`watch::Receiver::changed()`], which is itself cancel-safe.
        pub(super) async fn changed_value(
            &mut self,
        ) -> Result<SwitchZoneLifecycle, watch::error::RecvError> {
            loop {
                self.0.changed().await?;

                match &*self.0.borrow_and_update() {
                    SwitchZoneLifecycleInner::ConfigureForBoot {
                        zone_root,
                        response,
                    } => {
                        if let Some(response) = response.lock().unwrap().take()
                        {
                            return Ok(SwitchZoneLifecycle::ConfigureForBoot {
                                zone_root: Arc::clone(&zone_root),
                                response,
                            });
                        } else {
                            // This should be unreachable unless we spuriously
                            // wake up from `self.0.changed()` (and watch
                            // channels are not supposed to emit spurious
                            // wakeups!).
                            //
                            // The only way for us to see
                            // `SwitchZoneLifecycleInner::ConfigureForBoot` is
                            // if someone called
                            // `configure_switch_zone_before_boot()` on our
                            // sending half, and it always fills in `Some(_)`
                            // response. Therefore, the first time we see
                            // `ConfigureForBoot`, we'll always have
                            // `Some(response)`. We won't wake up again unless
                            // someone either calls
                            // `configure_switch_zone_before_boot()` again
                            // (which will fill in `Some(response)`, again) or
                            // if someone calls `mark_zone_uninstalled()` (which
                            // will put us in the `Uninstalled` arm below).
                            //
                            // If we happen to see this, just continue: wait for
                            // the next `.changed()` event: we can't do anything
                            // with this one.
                            continue;
                        }
                    }
                    SwitchZoneLifecycleInner::Uninstalled => {
                        return Ok(SwitchZoneLifecycle::Uninstalled);
                    }
                }
            }
        }
    }
}
use self::switch_zone_lifecycle::SwitchZoneLifecycle;
use self::switch_zone_lifecycle::SwitchZoneLifecycleReceiver;
use self::switch_zone_lifecycle::SwitchZoneLifecycleSender;

#[cfg(test)]
mod tests;
