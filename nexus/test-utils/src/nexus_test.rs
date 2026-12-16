// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Facilities for setting up the control plane for testing

use crate::ControlPlaneStarter;
use crate::ControlPlaneTestContextSledAgent;
use crate::RACK_UUID;
use crate::starter::PopulateCrdb;
use crate::starter::SledIndexAllocator;
use crate::starter::setup_with_config_impl;
use crate::starter::start_sled_agent;
use anyhow::Context;
#[cfg(feature = "omicron-dev")]
use anyhow::Result;
use anyhow::bail;
use camino::Utf8Path;
#[cfg(feature = "omicron-dev")]
use camino::Utf8PathBuf;
use dropshot::test_util::ClientTestContext;
use dropshot::test_util::LogContext;
use gateway_test_utils::setup::DEFAULT_SP_SIM_CONFIG;
use gateway_test_utils::setup::GatewayTestContext;
use nexus_config::NexusConfig;
use nexus_lockstep_client::types::BlueprintTarget;
use nexus_lockstep_client::types::BlueprintTargetSet;
use nexus_reconfigurator_planning::blueprint_builder::BlueprintBuilder;
use nexus_reconfigurator_planning::planner::PlannerRng;
use nexus_test_interface::NexusServer;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::BlueprintSource;
use nexus_types::deployment::ReflectsCollection;
use omicron_common::address::Ipv6Subnet;
use omicron_common::api::external::Name;
use omicron_common::api::external::UserId;
use omicron_common::api::internal::nexus::Certificate;
use omicron_sled_agent::sim;
use omicron_sled_agent::sim::SledCpuFamily;
use omicron_test_utils::dev;
use omicron_test_utils::dev::TestTempDir;
use omicron_test_utils::dev::poll;
use omicron_test_utils::dev::poll::wait_for_condition;
use omicron_test_utils::dev::poll::wait_for_watch_channel_condition;
use omicron_uuid_kinds::BlueprintUuid;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::RackUuid;
use omicron_uuid_kinds::SledUuid;
use oxide_update_engine_types::spec::merge_anyhow_list;
use oximeter_collector::Oximeter;
use oximeter_producer::Server as ProducerServer;
use sled_agent_types::early_networking::SwitchSlot;
use sled_agent_types::inventory::SledRole;
use sled_agent_types::inventory::WicketSshAuth;
use slog::debug;
use slog::info;
use sp_sim::SimRack;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::net::{Ipv6Addr, SocketAddrV6};
use std::ops::DerefMut;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use transient_dns_server::TransientDnsServer;

pub struct ControlPlaneBuilder<'a> {
    // required
    test_name: &'a str,

    // defaults provided by the builder
    nextra_sled_agents: u16,
    tls_cert: Option<Certificate>,
    nexus_config: NexusConfig,
    configure_second_nexus: bool,
}

impl<'a> ControlPlaneBuilder<'a> {
    pub fn new(test_name: &'a str) -> Self {
        ControlPlaneBuilder {
            test_name,
            nextra_sled_agents: 0,
            tls_cert: None,
            nexus_config: load_test_config(),
            configure_second_nexus: false,
        }
    }

    pub fn with_extra_sled_agents(mut self, nextra: u16) -> Self {
        self.nextra_sled_agents = nextra;
        self
    }

    pub fn with_tls_cert(mut self, tls_cert: Option<Certificate>) -> Self {
        self.tls_cert = tls_cert;
        self
    }

    pub fn with_second_nexus_configured(mut self, do_configure: bool) -> Self {
        self.configure_second_nexus = do_configure;
        self
    }

    pub fn customize_nexus_config(
        mut self,
        f: &dyn Fn(&mut NexusConfig) -> (),
    ) -> Self {
        f(&mut self.nexus_config);
        self
    }

    pub async fn start<N: NexusServer>(self) -> ControlPlaneTestContext<N> {
        let mut nexus_config = self.nexus_config;
        let starter =
            ControlPlaneStarter::<N>::new(self.test_name, &mut nexus_config);
        setup_with_config_impl(
            starter,
            PopulateCrdb::FromEnvironmentSeed,
            sim::SimMode::Explicit,
            self.tls_cert,
            self.nextra_sled_agents,
            DEFAULT_SP_SIM_CONFIG.into(),
            self.configure_second_nexus,
        )
        .await
    }
}

/// Helper for setting up the control plane for testing and accessing its parts
///
/// See [`ControlPlaneBuilder`] for setting one up.
pub struct ControlPlaneTestContext<N> {
    pub start_time: chrono::DateTime<chrono::Utc>,
    pub external_client: ClientTestContext,
    pub techport_client: ClientTestContext,
    pub internal_client: ClientTestContext,
    pub lockstep_client: ClientTestContext,
    pub server: N,
    pub database: dev::db::CockroachInstance,
    pub database_admin: omicron_cockroach_admin::Server,
    pub clickhouse: dev::clickhouse::ClickHouseDeployment,
    pub logctx: LogContext,
    pub sled_agents: Vec<ControlPlaneTestContextSledAgent>,
    pub(crate) sled_index_allocator: SledIndexAllocator,
    pub oximeter: Oximeter,
    pub producer: ProducerServer,
    pub gateway: BTreeMap<SwitchSlot, GatewayTestContext>,
    pub(crate) simrack: Option<Arc<SimRack>>,
    /// All dpd instances, whether currently running or not, indexed by switch
    /// slot.
    pub(crate) dendrite:
        RwLock<HashMap<SwitchSlot, dev::dendrite::DendriteInstance>>,
    pub mgd: HashMap<SwitchSlot, dev::maghemite::MgdInstance>,
    pub ddm: HashMap<SwitchSlot, dev::maghemite::DdmInstance>,
    pub external_dns_zone_name: String,
    pub external_dns: TransientDnsServer,
    pub internal_dns: TransientDnsServer,
    pub initial_blueprint_id: BlueprintUuid,
    pub silo_name: Name,
    pub user_name: UserId,
    pub password: String,

    pub(crate) debug_dropbox_dir: TestTempDir,
}

async fn blueprint_load_target(
    log: &slog::Logger,
    nexus: &nexus_lockstep_client::Client,
) -> Result<(BlueprintTarget, Blueprint), anyhow::Error> {
    info!(log, "editing current target blueprint");
    let target_blueprint = nexus
        .blueprint_target_view()
        .await
        .context("fetching current target config")?
        .into_inner();
    debug!(log, "found current target blueprint";
        "blueprint_id" => %target_blueprint.target_id
    );
    let blueprint = nexus
        .blueprint_view(target_blueprint.target_id.as_untyped_uuid())
        .await
        .with_context(|| {
            format!(
                "fetching current target blueprint {}",
                target_blueprint.target_id
            )
        })?
        .into_inner();
    debug!(log, "fetched current target blueprint";
        "blueprint_id" => %target_blueprint.target_id
    );
    Ok((target_blueprint, blueprint))
}

fn blueprint_builder_based_on<'a>(
    log: &slog::Logger,
    parent: &'a Blueprint,
) -> Result<BlueprintBuilder<'a>, anyhow::Error> {
    BlueprintBuilder::new_based_on(
        log,
        parent,
        ReflectsCollection::Indeterminate,
        "test-suite",
        PlannerRng::from_entropy(),
    )
    .with_context(|| {
        format!("creating BlueprintBuilder based on blueprint {}", parent.id)
    })
}

async fn blueprint_import_and_set_target(
    log: &slog::Logger,
    nexus: &nexus_lockstep_client::Client,
    target_blueprint: &BlueprintTarget,
    blueprint1: &Blueprint,
    blueprint2: &Blueprint,
) -> Result<(), anyhow::Error> {
    info!(log, "assembled new blueprint based on target";
        "current_target_id" => %blueprint1.id,
        "new_blueprint_id" => %blueprint2.id,
    );
    nexus.blueprint_import(blueprint2).await.with_context(|| {
        format!(
            "importing new blueprint {} (parent {})",
            blueprint2.id, blueprint1.id
        )
    })?;
    debug!(log, "imported new blueprint";
        "blueprint_id" => %blueprint2.id,
    );
    nexus
        .blueprint_target_set(&BlueprintTargetSet {
            enabled: target_blueprint.enabled,
            target_id: blueprint2.id,
        })
        .await
        .with_context(|| {
            format!(
                "setting blueprint {} (parent {}) as target",
                blueprint2.id, blueprint1.id
            )
        })?;
    info!(log, "finished editing target blueprint";
        "old_target_id" => %blueprint1.id,
        "new_target_id" => %blueprint2.id,
    );
    Ok(())
}

impl<N: NexusServer> ControlPlaneTestContext<N> {
    /// Return the first simulated ['sim::Server']
    pub fn first_sim_server(&self) -> &sim::Server {
        self.sled_agents[0].server()
    }

    /// Return the first simulated Sled Agent
    pub fn first_sled_agent(&self) -> &Arc<sim::SledAgent> {
        self.sled_agents[0].sled_agent()
    }

    pub fn first_sled_id(&self) -> SledUuid {
        self.sled_agents[0].sled_agent_id()
    }

    pub fn second_sled_id(&self) -> SledUuid {
        self.sled_agents[1].sled_agent_id()
    }

    pub fn all_sled_agents(&self) -> impl Iterator<Item = &sim::Server> {
        self.sled_agents.iter().map(|sa| sa.server())
    }

    /// Return an iterator over all sled agents except the first one
    pub fn extra_sled_agents(&self) -> impl Iterator<Item = &sim::Server> {
        self.all_sled_agents().skip(1)
    }

    /// Find a sled agent that doesn't match the provided ID
    pub fn find_sled_id_other_than(
        &self,
        exclude_sled: SledUuid,
    ) -> Option<SledUuid> {
        self.all_sled_agents()
            .find(|sa| sa.sled_agent.id != exclude_sled)
            .map(|sa| sa.sled_agent.id)
    }

    pub fn wildcard_silo_dns_name(&self) -> String {
        format!("*.sys.{}", self.external_dns_zone_name)
    }

    pub fn debug_dropbox_path(&self) -> &Utf8Path {
        self.debug_dropbox_dir.path()
    }

    /// Wait until at least one inventory collection has been inserted into the
    /// datastore, and the inventory watch channel is populated.
    ///
    /// # Panics
    ///
    /// Panics if an inventory collection is not found within `timeout`.
    pub async fn wait_for_at_least_one_inventory_collection(
        &self,
        timeout: Duration,
    ) {
        let mut inv_rx = self.server.inventory_load_rx();

        match wait_for_watch_channel_condition(
            &mut inv_rx,
            |inv| inv.is_some(),
            timeout,
        )
        .await
        {
            Ok(()) => (),
            Err(poll::WatchChannelError::TimedOut(elapsed)) => {
                panic!("no inventory collection found within {elapsed:?}");
            }
            Err(poll::WatchChannelError::SenderDropped) => {
                panic!(
                    "inventory watch channel sender dropped before a \
                     collection was available"
                );
            }
        }
    }

    /// Start a simulated sled agent partway through a test, waiting for the
    /// sled to be registered with Nexus and present in inventory. Also adds the
    /// sled to the target blueprint.
    ///
    /// The returned server must be held for as long as the sled should exist
    /// (dropping it shuts the sled agent down).
    ///
    /// Unlike sled agents started during setup, sleds added this way are not
    /// included in [`Self::all_sled_agents`].
    #[must_use = "dropping the returned server shuts the sled agent down"]
    pub async fn add_sled(
        &self,
        sled_id: SledUuid,
        sim_mode: sim::SimMode,
        cpu_family: SledCpuFamily,
    ) -> sim::Server {
        // Passing `NexusRegistration::WaitForCompletion` means Nexus knows
        // about the sled once this returns.
        let sled_agent = self
            .start_sim_sled(
                sled_id,
                RACK_UUID,
                sim_mode,
                cpu_family,
                sim::NexusRegistration::WaitForCompletion,
            )
            .await;

        // Ensure the sled shows up in inventory.
        self.collect_inventory_with_sled(sled_id).await;

        // Reconfigurator autoplanning is disabled in tests, so we must add the
        // sled to the target blueprint manually.
        self.add_sled_to_target_blueprint(sled_id).await;

        sled_agent
    }

    /// Start a simulated sled agent that doesn't register itself with Nexus.
    ///
    /// The returned server must be held for as long as the sled should exist
    /// (dropping it shuts the sled agent down).
    ///
    /// Because the sled is not registered, it does not show up in inventory.
    /// This method also does not add the sled to the target blueprint
    ///
    /// Unlike sled agents started during setup, sleds added this way are not
    /// included in [`Self::all_sled_agents`].
    #[must_use = "dropping the returned server shuts the sled agent down"]
    pub async fn start_unregistered_sled(
        &self,
        sled_id: SledUuid,
        rack_id: RackUuid,
    ) -> sim::Server {
        self.start_sim_sled(
            sled_id,
            rack_id,
            sim::SimMode::Explicit,
            SledCpuFamily::AmdMilan,
            // Manual means this Sled Agent doesn't register itself with Nexus.
            sim::NexusRegistration::Manual,
        )
        .await
    }

    async fn start_sim_sled(
        &self,
        sled_id: SledUuid,
        rack_id: RackUuid,
        sim_mode: sim::SimMode,
        cpu_family: SledCpuFamily,
        nexus_registration: sim::NexusRegistration,
    ) -> sim::Server {
        let sled_index = self.sled_index_allocator.next();
        let nexus_address = self.server.get_http_server_internal_address();

        start_sled_agent(
            self.logctx.log.new(slog::o!(
                "component" => "omicron_sled_agent::sim::Server",
                "sled_id" => sled_id.to_string(),
            )),
            nexus_address,
            sled_id,
            rack_id,
            sled_index,
            sim_mode,
            cpu_family,
            SledRole::Gimlet,
            &self.first_sled_agent().simulated_upstairs,
            nexus_registration,
        )
        .await
        .expect("started simulated sled agent")
    }

    /// Returns the number of simulated service processors in this test.
    pub fn num_sps(&self) -> usize {
        self.gateway
            .values()
            // because all gateways in a given `ControlPlaneTestContext` share
            // one simulated rack, just pick the first one.
            .next()
            .map(|gwctx| gwctx.simrack.num_sps())
            .unwrap_or(0)
    }

    /// Run an inventory collection and load it, ensuring that the loaded
    /// collection contains the sled ID.
    async fn collect_inventory_with_sled(&self, sled_id: SledUuid) {
        crate::background::run_inventory_collection(&self.lockstep_client)
            .await;
        crate::background::run_inventory_loader(&self.lockstep_client).await;

        let inv_rx = self.server.inventory_load_rx();
        let collection = inv_rx
            .borrow()
            .clone()
            .expect("inventory loader left a collection in the watch channel");
        assert!(
            collection.sled_agents.contains_key(&sled_id),
            "inventory collection {} contains sled {sled_id}",
            collection.id,
        );

        // We don't check that collection.id is the same as the CollectionUuid
        // returned from run_inventory_loader: it's technically possible (though
        // unlikely) that another collection ran in between. What we care about
        // is that the sled is visible.
    }

    /// Add a sled to the target blueprint, simulating part of what real Nexus
    /// would do.
    ///
    /// This marks the sled active and available for provisioning in the
    /// blueprint, though it doesn't add any disks or zones.
    ///
    /// Ideally this mangling with the lower-level `BlueprintBuilder` would go
    /// away and we would be able to do a full-fledged planning run instead, but
    /// that's a bit of a heavier lift.
    async fn add_sled_to_target_blueprint(&self, sled_id: SledUuid) {
        self.blueprint_edit_current_target(|builder| {
            let parent = builder.parent_blueprint();
            assert!(
                !parent.sleds.contains_key(&sled_id),
                "sled {sled_id} is not already in target blueprint {}",
                parent.id
            );
            builder
                .ensure_sled_exists(
                    sled_id,
                    Ipv6Subnet::new(Ipv6Addr::LOCALHOST),
                    WicketSshAuth::initial(),
                )
                .expect("ensured sled");
            builder.comment(format!("add sled {sled_id}"));
            Ok(())
        })
        .await
        .expect("edited target blueprint to add sled");

        crate::background::run_blueprint_loader(&self.lockstep_client).await;
        crate::background::run_blueprint_rendezvous(&self.lockstep_client)
            .await;
    }

    /// Modify the system by editing the current target blueprint.
    ///
    /// More precisely, this function:
    ///
    /// - fetches the current target blueprint
    /// - creates a new BlueprintBuilder based on it
    /// - invokes the caller's `edit_fn`, which may modify the builder however it
    ///   likes
    /// - generates a new blueprint (thus based on the current target)
    /// - uploads the new blueprint
    /// - sets the new blueprint as the current target, with the same `enabled`
    ///   state as the previous target
    ///
    /// Returns the previous and new target blueprints, in that order.
    ///
    /// This is the integration test counterpart of the live tests'
    /// `blueprint_edit_current_target`.
    ///
    /// ## Enabled state
    ///
    /// Unlike the live tests version, this function does not require the
    /// current target blueprint to be enabled. A disabled target blueprint
    /// means somebody doesn't want Reconfigurator running or doesn't want it
    /// using that blueprint. We don't want the test to inadvertently override
    /// that behavior in either direction. The live tests achieve this by
    /// refusing to run against a disabled target; integration tests start with
    /// blueprint execution disabled, so this function instead retains the
    /// current `enabled` state when setting the new target.
    ///
    /// ## Propagation
    ///
    /// Setting the new target activates the blueprint loader, but does not wait
    /// for it. Tests that depend on the new blueprint having been loaded (or on
    /// anything downstream of that, such as rendezvous tables) should run the
    /// relevant background tasks explicitly, e.g. with
    /// [`run_blueprint_loader`](crate::background::run_blueprint_loader).
    ///
    /// ## Errors
    ///
    /// This function fails if `edit_fn` fails, or if fetching, importing, or
    /// setting the target blueprint fails. The last of these can happen if
    /// another blueprint became the target after this function fetched the
    /// current one. (Integration tests have automatic planning disabled, so
    /// they generally shouldn't hit this race.)
    pub async fn blueprint_edit_current_target(
        &self,
        edit_fn: impl FnOnce(&mut BlueprintBuilder<'_>) -> Result<(), anyhow::Error>,
    ) -> Result<(Blueprint, Blueprint), anyhow::Error> {
        // General note about this function: we move as much of the non-generic
        // parts to separate functions as possible to avoid monomorphization bloat.

        let log = &self.logctx.log;
        let nexus = self.lockstep_client();

        // Fetch the current target configuration.
        let (target_blueprint, blueprint1) =
            blueprint_load_target(log, &nexus).await?;

        // Make a new builder based on that blueprint and use `edit_fn` to edit it.
        let mut builder = blueprint_builder_based_on(log, &blueprint1)?;
        edit_fn(&mut builder)?;

        // Assemble the new blueprint, import it, and make it the new target.
        let blueprint2 = builder.build(BlueprintSource::Test);
        blueprint_import_and_set_target(
            log,
            &nexus,
            &target_blueprint,
            &blueprint1,
            &blueprint2,
        )
        .await?;

        Ok((blueprint1, blueprint2))
    }

    pub fn internal_client(&self) -> nexus_client::Client {
        nexus_client::Client::new(
            &format!("http://{}", self.internal_client.bind_address),
            self.internal_client.client_log.clone(),
        )
        .expect("Nexus internal client")
    }

    pub fn lockstep_client(&self) -> nexus_lockstep_client::Client {
        nexus_lockstep_client::Client::new(
            &format!("http://{}", self.lockstep_client.bind_address),
            self.lockstep_client.client_log.clone(),
        )
        .expect("Nexus lockstep client")
    }

    /// Return the Dendrite proxy port for this slot.
    ///
    /// Returns `None` if the slot is empty or the instance is checked out by
    /// another caller.
    pub fn dendrite_port(&self, switch_slot: SwitchSlot) -> Option<u16> {
        self.dendrite
            .read()
            .unwrap()
            .get(&switch_slot)
            .map(dev::dendrite::DendriteInstance::port)
    }

    /// Return the address that the current dpd process for this slot listens
    /// on.
    ///
    /// Returns `None` if the slot is empty, the instance is checked out by
    /// another caller, or dpd has been stopped. Use the address only until the
    /// process stops.
    pub fn dendrite_backend_address(
        &self,
        switch_slot: SwitchSlot,
    ) -> Option<SocketAddrV6> {
        self.dendrite
            .read()
            .unwrap()
            .get(&switch_slot)
            .and_then(dev::dendrite::DendriteInstance::dpd_backend_address)
    }

    /// Take the Dendrite instance out of its switch slot.
    ///
    /// The guard provides mutable access to the instance without holding
    /// the map lock. Dropping the guard puts the instance back into its
    /// original slot.
    ///
    /// # Panics
    ///
    /// Panics if the instance is missing or already checked out by another
    /// caller.
    fn checkout_dendrite(
        &self,
        switch_slot: SwitchSlot,
    ) -> impl DerefMut<Target = dev::dendrite::DendriteInstance> + '_ {
        let instances = &self.dendrite;
        let dendrite = instances.write().unwrap().remove(&switch_slot);
        let dendrite = dendrite.unwrap_or_else(|| {
            panic!(
                "a dendrite instance should exist \
                 for switch slot {switch_slot:?}"
            );
        });
        scopeguard::guard(dendrite, move |dendrite| {
            instances
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(switch_slot, dendrite);
        })
    }

    /// Stop a Dendrite instance for testing failure scenarios.
    ///
    /// Panics if no Dendrite was found for the given switch slot, or it was
    /// already stopped. (But note that the Dendrite instance is temporarily
    /// removed from the switch slot while it is being stopped, so trying to
    /// call this function with the same switch slot concurrently may panic.)
    pub async fn stop_dendrite(&self, switch_slot: SwitchSlot) {
        use slog::debug;
        let log = &self.logctx.log;
        debug!(log, "Stopping Dendrite"; "switch_slot" => ?switch_slot);

        // Extract from mutex first to avoid holding lock across await
        let mut dendrite = self.checkout_dendrite(switch_slot);

        let prior_dpd_state = dendrite.stop_dpd().await.unwrap();
        assert_eq!(
            prior_dpd_state,
            dev::dendrite::PriorDpdState::Running,
            "dendrite should have been running before stop_dendrite"
        );
    }

    /// Cut off Nexus access to dpd through the proxy while dpd keeps running.
    ///
    /// The proxy refuses new connections and resets open ones. dpd can still
    /// contact Nexus and finish requests it has already received. Use
    /// [`crate::dpd_backend_client_for_switch`] to inspect switch state.
    ///
    /// [`Self::restart_dendrite`] points the proxy at the new dpd process and
    /// resumes forwarding.
    ///
    /// # Panics
    ///
    /// - The slot contains no Dendrite instance or another caller has it
    ///   already checked out.
    /// - dpd is stopped.
    /// - The proxy is not forwarding to the running dpd process, e.g., because
    ///   it is already isolated.
    /// - Isolation exceeds [`dev::dendrite::DENDRITE_ISOLATE_TIMEOUT`].
    ///
    /// # Cancel safety
    ///
    /// Dropping the future during retargeting puts the running dpd instance
    /// back into its slot. If the proxy has already switched to refusing
    /// connections, it remains isolated. In this case, the connection tasks
    /// still close their sockets.
    pub async fn isolate_dendrite(&self, switch_slot: SwitchSlot) {
        use slog::debug;
        let log = &self.logctx.log;
        debug!(log, "Isolating Dendrite"; "switch_slot" => ?switch_slot);

        let dendrite = self.checkout_dendrite(switch_slot);
        tokio::time::timeout(
            dev::dendrite::DENDRITE_ISOLATE_TIMEOUT,
            dendrite.isolate_dpd(),
        )
        .await
        .expect("isolated dpd within timeout")
        .unwrap();
    }

    /// Reconnect a Dendrite instance isolated with [`Self::isolate_dendrite`].
    ///
    /// # Panics
    ///
    /// - The slot contains no Dendrite instance or another caller has it
    ///   already checked out.
    /// - dpd is stopped.
    /// - The proxy is already forwarding connections.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future while it waits to retarget the proxy returns the
    /// instance to its slot and leaves the current target in place.
    pub async fn reconnect_dendrite(&self, switch_slot: SwitchSlot) {
        use slog::debug;
        let log = &self.logctx.log;
        debug!(log, "Reconnecting Dendrite"; "switch_slot" => ?switch_slot);

        let dendrite = self.checkout_dendrite(switch_slot);
        dendrite.reconnect_dpd().await.unwrap();
    }

    /// Restart a Dendrite instance for testing drift correction scenarios.
    ///
    /// Simulates a switch restart where DPD loses its programmed state.
    /// Restarts on the same port so test DNS stays valid.
    ///
    /// Works both when Dendrite is currently running (will stop and restart) or
    /// when it was previously stopped via [`Self::stop_dendrite`].
    ///
    /// Panics if no Dendrite was found for the given switch slot. (But note
    /// that the Dendrite instance is temporarily removed from the internal map
    /// while it is being restarted, so trying to call this function with the
    /// same switch slot concurrently may panic.)
    pub async fn restart_dendrite(&self, switch_slot: SwitchSlot) {
        use slog::debug;
        let log = self.logctx.log.new(slog::o!(
            "switch_slot" => format!("{switch_slot:?}"),
        ));
        debug!(log, "Restarting Dendrite");

        // Extract from mutex first to avoid holding the lock across an await
        // point. This does mean that while restart_dendrite is running, other
        // code wouldn't be able to find the dpd instance via the switch slot.
        let mut dendrite = self.checkout_dendrite(switch_slot);
        let port = dendrite.port();
        debug!(log, "Restarting dpd behind its proxy"; "port" => port);

        let prior_dpd_state = dendrite.restart_dpd().await.unwrap();
        debug!(log, "Restarted dpd"; "prior_dpd_state" => ?prior_dpd_state);

        // Wait for Dendrite to be ready before returning.
        // We check `switch_identifiers()` rather than just `dpd_uptime()`
        // because Nexus needs switch_identifiers to work to determine which
        // switch to program.
        let dpd_client = dpd_client::Client::new(
            &format!("http://[::1]:{port}"),
            dpd_client::ClientState {
                tag: String::from("test-restart-wait"),
                log: self.logctx.log.clone(),
            },
        )
        .expect("DPD client init");

        wait_for_condition(
            || async {
                match dpd_client.switch_identifiers().await {
                    Ok(_) => Ok(()),
                    Err(error) if error.is_retryable() => {
                        Err(dev::poll::CondCheckError::NotYet { status: None })
                    }
                    Err(error) => Err(dev::poll::CondCheckError::Failed(error)),
                }
            },
            &Duration::from_millis(50),
            &Duration::from_secs(60),
        )
        .await
        .expect("contacted dpd within timeout after restart");
    }

    pub async fn teardown(mut self) {
        let mut errors = Vec::new();
        self.server.close().await;
        errors.extend(
            self.database
                .cleanup()
                .await
                .context("cleaning up CockroachDB")
                .err(),
        );
        errors.extend(
            self.clickhouse
                .cleanup()
                .await
                .context("cleaning up ClickHouse")
                .err(),
        );

        // TODO: The sled agent and gateway teardowns panic internally. They
        // should bubble up errors instead, like all the other teardown steps,
        // and be added to the list of errors.
        for sled_agent in self.sled_agents {
            sled_agent.teardown().await;
        }

        errors.extend(
            self.oximeter.close().await.context("closing oximeter").err(),
        );
        errors.extend(
            self.producer
                .close()
                .await
                .context("closing the test metric producer")
                .err(),
        );
        for (_, gateway) in self.gateway {
            gateway.teardown().await;
        }
        errors.extend(
            teardown_shared_simrack(self.simrack)
                .await
                .context("tearing down the simulated SP rack")
                .err(),
        );
        for (switch_slot, dendrite) in self.dendrite.into_inner().unwrap() {
            errors.extend(
                dendrite
                    .cleanup()
                    .await
                    .with_context(|| {
                        format!("cleaning up dendrite for {switch_slot:?}")
                    })
                    .err(),
            );
        }
        for (switch_slot, mut mgd) in self.mgd {
            errors.extend(
                mgd.cleanup()
                    .await
                    .with_context(|| {
                        format!("cleaning up mgd for {switch_slot:?}")
                    })
                    .err(),
            );
        }
        for (switch_slot, mut ddm) in self.ddm {
            errors.extend(
                ddm.cleanup()
                    .await
                    .with_context(|| {
                        format!("cleaning up ddm for {switch_slot:?}")
                    })
                    .err(),
            );
        }
        expect_clean_teardown(errors);
        self.debug_dropbox_dir.cleanup_successful();
        self.logctx.cleanup_successful();
    }
}

pub fn load_test_config() -> NexusConfig {
    // We load as much configuration as we can from the test suite configuration
    // file.  In practice, TestContext requires that:
    //
    // - the Nexus TCP listen port be 0,
    // - the CockroachDB TCP listen port be 0, and
    // - if the log will go to a file then the path must be the sentinel value
    //   "UNUSED".
    //
    // (See LogContext::new() for details.)  Given these restrictions, it may
    // seem barely worth reading a config file at all.  However, developers can
    // change the logging level and local IP if they want, and as we add more
    // configuration options, we expect many of those can be usefully configured
    // (and reconfigured) for the test suite.
    let config_file_path = Utf8Path::new("tests/config.test.toml");
    NexusConfig::from_file(config_file_path)
        .expect("failed to load config.test.toml")
}

/// Setup routine to use for `omicron-dev`. Use [`ControlPlaneBuilder`] for
/// tests.
///
/// The main difference from tests is that this routine ensures the seed tarball
/// exists (or creates a seed tarball if it doesn't exist). For tests, this
/// should be done in the `crdb-seed` setup script.
#[cfg(feature = "omicron-dev")]
pub async fn omicron_dev_setup_with_config<N: NexusServer>(
    config: &mut NexusConfig,
    extra_sled_agents: u16,
    gateway_config_file: Utf8PathBuf,
) -> Result<ControlPlaneTestContext<N>> {
    let starter = ControlPlaneStarter::<N>::new("omicron-dev", config);

    let log = &starter.logctx.log;
    slog::debug!(log, "Ensuring seed tarball exists");

    // Start up a ControlPlaneTestContext, which tautologically sets up
    // everything needed for a simulated control plane.
    let why_invalidate =
        omicron_test_utils::dev::seed::should_invalidate_seed();
    let (seed_tar, status) =
        omicron_test_utils::dev::seed::ensure_seed_tarball_exists(
            log,
            why_invalidate,
        )
        .await
        .context("error ensuring seed tarball exists")?;
    status.log(log, &seed_tar);

    Ok(setup_with_config_impl(
        starter,
        PopulateCrdb::FromSeed { input_tar: seed_tar },
        sim::SimMode::Auto,
        None,
        extra_sled_agents,
        gateway_config_file,
        true,
    )
    .await)
}

/// Tear down a shared SP rack, assuming all other references to it have been
/// dropped.
///
/// Returns an error if any other references still exist.
pub(crate) async fn teardown_shared_simrack(
    simrack: Option<Arc<SimRack>>,
) -> anyhow::Result<()> {
    match simrack {
        Some(simrack) => {
            let Some(simrack) = Arc::into_inner(simrack) else {
                bail!(
                    "something other than the MGS instances still holds a \
                     reference to the simulated SP rack, so it could not be \
                     torn down"
                );
            };
            simrack.teardown().await
        }
        None => Ok(()),
    }
}

pub(crate) fn expect_clean_teardown(errors: Vec<anyhow::Error>) {
    if errors.is_empty() {
        return;
    }
    let error = merge_anyhow_list(errors);
    panic!("control plane test components were torn down cleanly: {error:?}");
}
