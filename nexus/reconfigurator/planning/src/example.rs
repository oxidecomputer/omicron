// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Example blueprints

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::hash::Hash;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::sync::Arc;

use crate::blueprint_builder::BlueprintBuilder;
use crate::blueprint_editor::ExternalNetworkingAllocator;
use crate::planner::Planner;
use crate::planner::rng::PlannerRng;
use crate::system::RotStateOverrides;
use crate::system::SimulatedSledResources;
use crate::system::SledBuilder;
use crate::system::SystemDescription;
use anyhow::bail;
use chrono::{DateTime, Utc};
use nexus_inventory::CollectionBuilderRng;
use nexus_types::deployment::Blueprint;
use nexus_types::deployment::BlueprintArtifactMeasurements;
use nexus_types::deployment::BlueprintArtifactVersion;
use nexus_types::deployment::BlueprintHostPhase2DesiredContents;
use nexus_types::deployment::BlueprintHostPhase2DesiredSlots;
use nexus_types::deployment::BlueprintMeasurements;
use nexus_types::deployment::BlueprintSingleMeasurement;
use nexus_types::deployment::BlueprintSource;
use nexus_types::deployment::ClickhouseMode;
use nexus_types::deployment::ClickhousePolicy;
use nexus_types::deployment::ExpectedVersion;
use nexus_types::deployment::OmicronZoneNic;
use nexus_types::deployment::OperatorNexusConfig;
use nexus_types::deployment::PlanningInput;
use nexus_types::deployment::ReflectsCollection;
use nexus_types::deployment::SledFilter;
use nexus_types::deployment::TargetReleaseDescription;
use nexus_types::deployment::UpstreamNtpConfig;
use nexus_types::external_api::sled::SledPolicy;
use nexus_types::inventory::Collection;
use nexus_types::tuf_repo::TufRepoDescription;
use omicron_common::address::Ipv4Range;
use omicron_common::policy::COCKROACHDB_REDUNDANCY;
use omicron_common::policy::CRUCIBLE_PANTRY_REDUNDANCY;
use omicron_common::policy::INTERNAL_DNS_REDUNDANCY;
use omicron_common::policy::OXIMETER_REDUNDANCY;
use omicron_uuid_kinds::GenericUuid;
use omicron_uuid_kinds::SledKind;
use omicron_uuid_kinds::VnicUuid;
use semver::Version;
use sled_agent_types::inventory::SledRole;
use sled_agent_types::inventory::ZoneKind;
use tufaceous::edit::ArtifactSetExt;
use tufaceous_artifact::ArtifactHash;
use tufaceous_artifact::ArtifactSet;
use tufaceous_artifact::ArtifactVersion;
use tufaceous_artifact::KnownArtifactTags;
use tufaceous_artifact::OsBoard;
use tufaceous_artifact::OsPhase1Tags;
use tufaceous_artifact::OsPhase2Tags;
use tufaceous_artifact::OsVariant;
use tufaceous_artifact::RotSlot;
use tufaceous_artifact::RotTags;
use typed_rng::TypedUuidRng;

/// Stateful PRNG for generating simulated systems.
///
/// When generating a succession of simulated systems, this stateful PRNG allows
/// for reproducible generation of those systems after setting an initial seed.
/// The PRNGs are structured in tree form as much as possible, so that (for
/// example) if one part of the system decides to change how many sleds are in
/// the system, it can do so without affecting other UUIDs.
///
/// We have a number of existing tests that manually set seeds for individual
/// RNG instances. The old-style seeds have been kept around for backwards
/// compatibility. Newer tests should use this struct to generate their RNGs
/// instead, since it conveniently tracks generation numbers for each seed.
#[derive(Clone, Debug)]
pub struct SimRngState {
    seed: String,
    // Generation numbers for each RNG type.
    system_rng_gen: u64,
    collection_rng_gen: u64,
    planner_rng_gen: u64,
    // TODO: Currently, sled IDs are used to generate UUIDs to mutate the
    // system. This should be replaced in the future with a richer simulation
    // framework.
    sled_id_rng_gen: u64,
}

impl SimRngState {
    pub fn from_seed(seed: &str) -> Self {
        Self {
            seed: seed.to_string(),
            system_rng_gen: 0,
            collection_rng_gen: 0,
            planner_rng_gen: 0,
            sled_id_rng_gen: 0,
        }
    }

    pub fn seed(&self) -> &str {
        &self.seed
    }

    pub fn next_system_rng(&mut self) -> ExampleSystemRng {
        // Different behavior for the first system_rng_gen is a bit weird, but
        // it retains backwards compatibility with existing tests -- it means
        // that generated UUIDs particularly in fixtures don't change.
        self.system_rng_gen += 1;
        if self.system_rng_gen == 1 {
            ExampleSystemRng::from_seed(self.seed.as_str())
        } else {
            ExampleSystemRng::from_seed((
                self.seed.as_str(),
                self.system_rng_gen,
            ))
        }
    }

    pub fn next_collection_rng(&mut self) -> CollectionBuilderRng {
        self.collection_rng_gen += 1;
        // We don't need to pass in extra bits unique to collections, because
        // `CollectionBuilderRng` adds its own.
        let seed = (self.seed.as_str(), self.collection_rng_gen);
        CollectionBuilderRng::from_seed(seed)
    }

    pub fn next_planner_rng(&mut self) -> PlannerRng {
        self.planner_rng_gen += 1;
        // We don't need to pass in extra bits unique to the planner, because
        // `PlannerRng` adds its own.
        PlannerRng::from_seed((self.seed.as_str(), self.planner_rng_gen))
    }

    pub fn next_sled_id_rng(&mut self) -> TypedUuidRng<SledKind> {
        self.sled_id_rng_gen += 1;
        TypedUuidRng::from_seed(
            self.seed.as_str(),
            ("sled-id-rng", self.sled_id_rng_gen),
        )
    }
}

#[derive(Debug, Clone)]
pub struct ExampleSystemRng {
    seed: String,
    sled_rng: TypedUuidRng<SledKind>,
    collection_rng: CollectionBuilderRng,
    // ExampleSystem instances generate two blueprints: create RNGs for both.
    blueprint1_rng: PlannerRng,
    blueprint2_rng: PlannerRng,
}

impl ExampleSystemRng {
    pub fn from_seed<H: Hash + fmt::Debug>(seed: H) -> Self {
        // This is merely "ExampleSystem" for backwards compatibility with
        // existing test fixtures.
        let sled_rng = TypedUuidRng::from_seed(&seed, "ExampleSystem");
        // We choose to make our own collection and blueprint RNGs rather than
        // passing them in via `SimRngState`. This means that `SimRngState` is
        // influenced as little as possible by the specifics of how
        // `ExampleSystem` instances are generated, and RNG stability is
        // maintained.
        let collection_rng = CollectionBuilderRng::from_seed((
            &seed,
            "ExampleSystem collection",
        ));
        let blueprint1_rng =
            PlannerRng::from_seed((&seed, "ExampleSystem initial"));
        let blueprint2_rng =
            PlannerRng::from_seed((&seed, "ExampleSystem make_zones"));
        Self {
            seed: format!("{:?}", seed),
            sled_rng,
            collection_rng,
            blueprint1_rng,
            blueprint2_rng,
        }
    }
}

/// An example generated system, along with a consistent planning input and
/// collection.
///
/// The components of this struct are generated together and match each other.
/// The planning input and collection represent database input and inventory
/// that would be collected from a system matching the system description.
#[derive(Clone, Debug)]
pub struct ExampleSystem {
    pub system: SystemDescription,
    pub input: PlanningInput,
    pub collection: Collection,
    /// The initial blueprint that was used to describe the system.
    pub initial_blueprint: Arc<Blueprint>,
}

/// Returns a collection, planning input, and blueprint describing a pretty
/// simple system.
///
/// The test name is used as the RNG seed.
pub fn example(
    log: &slog::Logger,
    test_name: &str,
) -> (Collection, PlanningInput, Blueprint) {
    let (example, blueprint) =
        ExampleSystemBuilder::new(log, test_name).build();
    (example.collection, example.input, blueprint)
}

/// What [`ExampleSystemBuilder::build`] uses to construct the
/// [`ClickhousePolicy`] for the [`SystemDescription`] it builds.
///
/// This solves a small problem: [`ClickhousePolicy::time_created`] records the
/// time the policy was created, but we don't know what time that ought to be
/// until [`ExampleSystemBuilder::build`] is called. At that point, the time
/// should be one of three things (in the following order of precedence):
///
///   - The value provided in [`ExampleSystemBuilder::clickhouse_policy`], if it
///     was called.
///   - The value provided to [`ExampleSystemBuilder::now`], if it was called.
///   - The value of [`Utc::now`] at the time when the `ExampleSystemBuilder`
///     was first created, if neither of the above methods was called.
///
/// Aside from [`ExampleSystemBuilder::clickhouse_policy`], the caller can also
/// influence the policy using [`ExampleSystemBuilder::all_zone_types`], which
/// deploys replicated Clickhouse. This can be called at any point prior to
/// [`ExampleSystemBuilder::build`], and [`ExampleSystemBuilder::now`] still
/// needs to do the right thing regardless of ordering.
///
/// So we don't store a `ClickhousePolicy` directly in `ExampleSystemBuilder`.
/// Instead we store a `BuilderClickhousePolicy` as a sort of placeholder, which
/// tells us what to eventually construct in [`ExampleSystemBuilder::build`].
#[derive(Debug, Clone)]
enum BuilderClickhousePolicy {
    /// The default policy used by [`ExampleSystemBuilder`]: only single-node
    /// Clickhouse is deployed. See [`ClickhouseMode::SingleNodeOnly`].
    SingleNodeOnly,
    /// The policy set when [`ExampleSystemBuilder::all_zone_types`] is called:
    /// replicated Clickhouse is deployed alongside single-node Clickhouse. See
    /// [`ClickhouseMode::Both`].
    Both,
    /// The policy set in [`ExampleSystemBuilder::clickhouse_policy`]. Note that
    /// the given policy's `time_created` will be used as is, instead of the
    /// value provided to [`ExampleSystemBuilder::now`].
    Provided(ClickhousePolicy),
}

impl BuilderClickhousePolicy {
    /// Returns the policy, with `time_created` set to `now` unless the caller
    /// provided the policy in [`ExampleSystemBuilder::clickhouse_policy`].
    fn to_policy(&self, now: DateTime<Utc>) -> ClickhousePolicy {
        // A policy's version only matters to the datastore, which uses it as
        // a generation number (i.e. for optimistic concurrency). Nothing that
        // consumes an example system, neither tests nor simulators, ever reads
        // it, so we just use a dummy version here.
        //
        // We use 0 specifically because the datastore requires positive values
        // for `version`; if this ever inadvertently gets to the datastore in a
        // real system, it will be rejected.
        const DUMMY_VERSION: u32 = 0;

        match self {
            Self::SingleNodeOnly => ClickhousePolicy {
                version: DUMMY_VERSION,
                mode: ClickhouseMode::SingleNodeOnly,
                time_created: now,
            },
            Self::Both => ClickhousePolicy {
                version: DUMMY_VERSION,
                mode: ClickhouseMode::Both {
                    target_servers: 2,
                    target_keepers: 3,
                },
                time_created: now,
            },
            Self::Provided(policy) => policy.clone(),
        }
    }
}

/// A builder for the example system.
#[derive(Debug, Clone)]
pub struct ExampleSystemBuilder {
    log: slog::Logger,
    rng: ExampleSystemRng,
    sled_settings: Vec<BuilderSledSettings>,
    // Default resources for every sled without a per-sled override.
    sled_resources: SimulatedSledResources,
    // TODO: Store a Policy struct instead of these fields:
    // https://github.com/oxidecomputer/omicron/issues/6803
    ndisks_per_sled: u8,
    // None means nsleds
    nexus_count: Option<ZoneCount>,
    internal_dns_count: ZoneCount,
    external_dns_count: ZoneCount,
    crucible_pantry_count: ZoneCount,
    oximeter_count: ZoneCount,
    cockroachdb_count: ZoneCount,
    boundary_ntp_count: ZoneCount,
    clickhouse_policy: BuilderClickhousePolicy,
    scrimlet_count: u8,
    create_zones: bool,
    create_disks_in_blueprint: bool,
    target_release: TargetReleaseDescription,
    now: DateTime<Utc>,
}

impl ExampleSystemBuilder {
    /// The default number of sleds in the example system.
    pub const DEFAULT_N_SLEDS: usize = 3;

    /// The default number of external DNS instances in the example system.
    ///
    /// The default value is picked for backwards compatibility -- we may wish
    /// to revisit it in the future.
    pub const DEFAULT_EXTERNAL_DNS_COUNT: usize = 0;

    pub fn new(log: &slog::Logger, test_name: &str) -> Self {
        let rng = ExampleSystemRng::from_seed(test_name);
        Self::new_with_rng(log, rng)
    }

    pub fn new_with_rng(log: &slog::Logger, rng: ExampleSystemRng) -> Self {
        Self {
            log: log.new(slog::o!(
                "component" => "ExampleSystem",
                "rng_seed" => rng.seed.clone(),
            )),
            rng,
            sled_settings: vec![
                BuilderSledSettings::default();
                Self::DEFAULT_N_SLEDS
            ],
            sled_resources: SimulatedSledResources::default(),
            ndisks_per_sled: SledBuilder::DEFAULT_NPOOLS,
            nexus_count: None,
            internal_dns_count: ZoneCount(INTERNAL_DNS_REDUNDANCY),
            external_dns_count: ZoneCount(Self::DEFAULT_EXTERNAL_DNS_COUNT),
            crucible_pantry_count: ZoneCount(CRUCIBLE_PANTRY_REDUNDANCY),
            oximeter_count: ZoneCount(0),
            cockroachdb_count: ZoneCount(0),
            boundary_ntp_count: ZoneCount(0),
            clickhouse_policy: BuilderClickhousePolicy::SingleNodeOnly,
            scrimlet_count: 0,
            create_zones: true,
            create_disks_in_blueprint: true,
            target_release: TargetReleaseDescription::Initial,
            now: Utc::now(),
        }
    }

    /// Set the time recorded in the [`SystemDescription`] and [`Collection`]
    /// that [`Self::build`] returns. If this is not set, the default timestamp
    /// is the wall-clock time ([`Utc::now`]) at the moment the builder is
    /// created.
    ///
    /// Note that this time _isn't_ used for the [`Blueprint`]s that
    /// [`Self::build`] returns; the blueprints just use the wall-clock time at
    /// the moment they're created. This is only because the current callers
    /// don't happen to care about it (specifically, the reconfigurator sim
    /// always uses wall-clock time, and the fault management sim doesn't use
    /// blueprints). If this ever changes, we should update [`BlueprintBuilder`]
    /// to take an optional timestamp.
    pub fn now(mut self, now: DateTime<Utc>) -> Self {
        self.now = now;
        self
    }

    /// Set the number of sleds in the example system.
    ///
    /// Currently, this value can be anywhere between 0 and 5. (More can be
    /// added in the future if necessary.)
    pub fn nsleds(mut self, nsleds: usize) -> Self {
        self.sled_settings.resize(nsleds, BuilderSledSettings::default());
        self
    }

    /// Set the number of disks per sled in the example system.
    ///
    /// The default value is [`SledBuilder::DEFAULT_NPOOLS`]. A value of 0 is
    /// permitted.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn ndisks_per_sled(mut self, ndisks_per_sled: u8) -> Self {
        self.ndisks_per_sled = ndisks_per_sled;
        self
    }

    /// Set the number of sleds that identify as Scrimlets in the example
    /// system.
    ///
    /// The default value is 0.
    pub fn scrimlet_count(mut self, scrimlet_count: u8) -> Self {
        self.scrimlet_count = scrimlet_count;
        self
    }

    /// Set the number of Nexus instances in the example system.
    ///
    /// The default value is the same as the number of sleds (i.e. one Nexus
    /// instance per sled). A value of 0 is permitted.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn nexus_count(mut self, nexus_count: usize) -> Self {
        self.nexus_count = Some(ZoneCount(nexus_count));
        self
    }

    /// Set the number of internal DNS instances in the example system.
    ///
    /// The default value is [`INTERNAL_DNS_REDUNDANCY`]. A value anywhere
    /// between 0 and [`INTERNAL_DNS_REDUNDANCY`], inclusive, is permitted.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn internal_dns_count(
        mut self,
        internal_dns_count: usize,
    ) -> anyhow::Result<Self> {
        if internal_dns_count > INTERNAL_DNS_REDUNDANCY {
            anyhow::bail!(
                "internal_dns_count {} is greater than INTERNAL_DNS_REDUNDANCY {}",
                internal_dns_count,
                INTERNAL_DNS_REDUNDANCY,
            );
        }
        self.internal_dns_count = ZoneCount(internal_dns_count);
        Ok(self)
    }

    /// Set the number of external DNS instances in the example system.
    ///
    /// The default value is [`Self::DEFAULT_EXTERNAL_DNS_COUNT`]. A value
    /// anywhere between 0 and 30, inclusive, is permitted. (The limit of 30 is
    /// primarily to simplify the implementation.)
    ///
    /// Each DNS server is assigned an address in the 198.51.100.x range.
    pub fn external_dns_count(
        mut self,
        external_dns_count: usize,
    ) -> anyhow::Result<Self> {
        if external_dns_count > 30 {
            anyhow::bail!(
                "external_dns_count {} is greater than 30",
                external_dns_count,
            );
        }
        self.external_dns_count = ZoneCount(external_dns_count);
        Ok(self)
    }

    /// Set the number of Crucible pantry instances in the example system.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn crucible_pantry_count(
        mut self,
        crucible_pantry_count: usize,
    ) -> Self {
        self.crucible_pantry_count = ZoneCount(crucible_pantry_count);
        self
    }

    /// Set the number of Oximeter instances in the example system.
    ///
    /// The default value is 0. A value of 0 is permitted.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn oximeter_count(mut self, oximeter_count: usize) -> Self {
        self.oximeter_count = ZoneCount(oximeter_count);
        self
    }

    /// Set the number of CockroachDB instances in the example system.
    ///
    /// The default value is 0. A value of 0 is permitted.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn cockroachdb_count(mut self, cockroachdb_count: usize) -> Self {
        self.cockroachdb_count = ZoneCount(cockroachdb_count);
        self
    }

    /// Set the number of boundary NTP zones in the example system.
    ///
    /// This implicitly controls the number of internal NTP zones in the system.
    /// Each sled with no boundary NTP zone gets an internal NTP zone.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn boundary_ntp_count(mut self, boundary_ntp_count: usize) -> Self {
        self.boundary_ntp_count = ZoneCount(boundary_ntp_count);
        self
    }

    /// Set the Clickhouse policy for the example system.
    ///
    /// The default is that only single-node Clickhouse is deployed.
    ///
    /// If [`Self::create_zones`] is set to `false`, this is ignored.
    pub fn clickhouse_policy(mut self, policy: ClickhousePolicy) -> Self {
        self.clickhouse_policy = BuilderClickhousePolicy::Provided(policy);
        self
    }

    /// Configure the example system to deploy all supported zone types.
    ///
    /// This sets up 5 sleds with enough of each service to cover every
    /// `ZoneKind` variant, including oximeter, CockroachDB, boundary NTP,
    /// external DNS, and replicated ClickHouse.
    pub fn all_zone_types(self) -> anyhow::Result<Self> {
        let mut builder = self
            .nsleds(5)
            .oximeter_count(OXIMETER_REDUNDANCY)
            .cockroachdb_count(COCKROACHDB_REDUNDANCY)
            .boundary_ntp_count(2)
            .external_dns_count(1)?;
        builder.clickhouse_policy = BuilderClickhousePolicy::Both;
        Ok(builder)
    }

    /// Create zones in the example system.
    ///
    /// The default is `true`.
    pub fn create_zones(mut self, create_zones: bool) -> Self {
        self.create_zones = create_zones;
        self
    }

    /// Create disks in the blueprint.
    ///
    /// The default is `true`.
    ///
    /// If [`Self::ndisks_per_sled`] is set to 0, then this is implied: if no
    /// disks are created, then the blueprint won't have any disks.
    pub fn create_disks_in_blueprint(mut self, create: bool) -> Self {
        self.create_disks_in_blueprint = create;
        self
    }

    /// Set the policy for a sled in the example system by index.
    ///
    /// Returns an error if `index >= nsleds`.
    pub fn with_sled_policy(
        mut self,
        index: usize,
        policy: SledPolicy,
    ) -> anyhow::Result<Self> {
        let Some(settings) = self.sled_settings.get_mut(index) else {
            bail!(
                "sled index {} out of range (0..{})",
                index,
                self.sled_settings.len(),
            );
        };
        settings.policy = policy;
        Ok(self)
    }

    /// Set the default hardware resources for sleds in the example system.
    ///
    /// To override a particular sled's resources, use [`Self::with_sled_resources`].
    pub fn sled_resources(mut self, resources: SimulatedSledResources) -> Self {
        self.sled_resources = resources;
        self
    }

    /// Override the hardware resources for a sled in the example system by
    /// index.
    ///
    /// Returns an error if `index >= nsleds`.
    pub fn with_sled_resources(
        mut self,
        index: usize,
        resources: SimulatedSledResources,
    ) -> anyhow::Result<Self> {
        let Some(settings) = self.sled_settings.get_mut(index) else {
            bail!(
                "sled index {} out of range (0..{})",
                index,
                self.sled_settings.len(),
            );
        };
        settings.resources = Some(resources);
        Ok(self)
    }

    /// Set the target release to an initial `0.0.1` version, and image sources to
    /// Artifact corresponding to the release.
    pub fn with_target_release_0_0_1(mut self) -> anyhow::Result<Self> {
        const VERSION: Version = Version::new(0, 0, 1);

        let repo = TufRepoDescription {
            artifacts: ArtifactSet::fake(ArtifactVersion::new(
                VERSION.to_string(),
            )?)?,
            metadata: BTreeMap::new(),
            system_version: VERSION,
            hash: ArtifactHash([0; 32]),
            file_name: "repo.zip".to_owned(),
        };
        self.target_release = TargetReleaseDescription::TufRepo(repo);
        Ok(self)
    }

    fn get_nexus_zones(&self) -> ZoneCount {
        self.nexus_count.unwrap_or(ZoneCount(self.sled_settings.len()))
    }

    pub fn get_internal_dns_zones(&self) -> usize {
        self.internal_dns_count.0
    }

    pub fn get_external_dns_zones(&self) -> usize {
        self.external_dns_count.0
    }

    pub fn get_oximeter_zones(&self) -> usize {
        self.oximeter_count.0
    }

    pub fn get_cockroachdb_zones(&self) -> usize {
        self.cockroachdb_count.0
    }

    pub fn get_boundary_ntp_count(&self) -> usize {
        self.boundary_ntp_count.0
    }

    /// Create a new example system with the given modifications.
    ///
    /// Return the system, and the initial blueprint that matches it.
    pub fn build(&self) -> (ExampleSystem, Blueprint) {
        let nexus_count = self.get_nexus_zones();
        let clickhouse_policy = self.clickhouse_policy.to_policy(self.now);

        slog::debug!(
            &self.log,
            "Creating example system";
            "nsleds" => self.sled_settings.len(),
            "ndisks_per_sled" => self.ndisks_per_sled,
            "nexus_count" => nexus_count.0,
            "internal_dns_count" => self.internal_dns_count.0,
            "external_dns_count" => self.external_dns_count.0,
            "crucible_pantry_count" => self.crucible_pantry_count.0,
            "oximeter_count" => self.oximeter_count.0,
            "cockroachdb_count" => self.cockroachdb_count.0,
            "boundary_ntp_count" => self.boundary_ntp_count.0,
            "clickhouse_policy" => ?clickhouse_policy,
            "create_zones" => self.create_zones,
            "create_disks_in_blueprint" => self.create_disks_in_blueprint,
        );

        let mut rng = self.rng.clone();

        let mut system = SystemDescription::new_with_timestamp(self.now);
        // Update the system's target counts with the counts configured by the
        // caller.  The target counts are essentially planner configuration
        // (part of system policy).  The idea here is to configure the resulting
        // system's policy to match what the user configured so that if you were
        // to run the planner on it (with planning input generated from the
        // SystemDescription, which is what we're configuring here), it would be
        // happy with the system we've created and wouldn't try to add/remove
        // zones if what the caller configured differs from the defaults.
        //
        // Note that external DNS does not get configured in this way because
        // the target count is determined from the number of distinct external
        // IPs configured for the external DNS servers.
        system
            .set_target_nexus_zone_count(nexus_count.0)
            .set_target_internal_dns_zone_count(self.internal_dns_count.0)
            .set_target_crucible_pantry_zone_count(self.crucible_pantry_count.0)
            .set_target_oximeter_zone_count(self.oximeter_count.0)
            .set_target_cockroachdb_zone_count(self.cockroachdb_count.0)
            .set_target_boundary_ntp_zone_count(self.boundary_ntp_count.0);

        // Set the clickhouse policy
        system.clickhouse_policy(clickhouse_policy.clone());

        // Set the target release if one is available. We don't do this
        // unconditionally because we don't want the target release generation
        // number to be incremented if self.target_release is
        // TargetReleaseDescription::Initial.
        if let TargetReleaseDescription::TufRepo(_) = &self.target_release {
            system.set_target_release(self.target_release.clone());
        }

        let sled_ids_with_settings: Vec<_> = self
            .sled_settings
            .iter()
            .enumerate()
            .map(|(i, settings)| {
                let role = if i < usize::from(self.scrimlet_count) {
                    SledRole::Scrimlet
                } else {
                    SledRole::Gimlet
                };

                (rng.sled_rng.next(), settings, role)
            })
            .collect();

        for (sled_id, settings, role) in &sled_ids_with_settings {
            let _ = system
                .sled_with_timestamp(
                    SledBuilder::new()
                        .id(*sled_id)
                        .sled_role(*role)
                        .npools(self.ndisks_per_sled)
                        .policy(settings.policy)
                        .resources(
                            settings.resources.unwrap_or(self.sled_resources),
                        ),
                    self.now,
                )
                .unwrap();
        }

        // Add as many external IPs as is necessary for external DNS zones. We
        // pick addresses in the TEST-NET-2 (RFC 5737) range.
        if self.external_dns_count.0 > 0 {
            let mut builder =
                system.external_ip_policy().clone().into_builder();
            builder
                .push_service_pool_ipv4_range(
                    Ipv4Range::new(
                        "198.51.100.1".parse::<Ipv4Addr>().unwrap(),
                        "198.51.100.30".parse::<Ipv4Addr>().unwrap(),
                    )
                    .unwrap(),
                )
                .unwrap();
            for i in 0..self.external_dns_count.0 {
                let lo = (i + 1)
                    .try_into()
                    .expect("external_dns_count is always <= 30");
                builder
                    .add_external_dns_ip(IpAddr::V4(Ipv4Addr::new(
                        198, 51, 100, lo,
                    )))
                    .expect("test IPs are valid service IPs");
            }
            system.set_external_ip_policy(builder.build());
        }

        let mut input_builder = system
            .to_planning_input_builder(Arc::new(
                // Start with an empty blueprint.
                BlueprintBuilder::build_empty_seeded(
                    "test suite",
                    &mut rng.blueprint1_rng,
                ),
            ))
            .expect("failed to make planning input builder");

        let base_input = input_builder.clone().build();
        let initial_blueprint = Arc::clone(&base_input.parent_blueprint());

        // Now make a blueprint and collection with some zones on each sled.
        let mut builder = BlueprintBuilder::new_based_on(
            &self.log,
            &initial_blueprint,
            ReflectsCollection::Indeterminate,
            "test suite",
            rng.blueprint2_rng,
        )
        .unwrap();
        Planner::update_builder_from_planning_input(&mut builder, &base_input)
            .expect("updated builder from planning input");

        let discretionary_sled_count =
            base_input.all_sled_ids(SledFilter::Discretionary).count();
        let mut external_networking_alloc =
            ExternalNetworkingAllocator::from_current_zones(
                &builder,
                base_input.external_ip_policy(),
            )
            .expect("constructed ExternalNetworkingAllocator");

        // * Create disks and non-discretionary zones on all sleds.
        // * Only create discretionary zones on discretionary sleds.
        let mut discretionary_ix = 0;
        for (sled_id, sled_details) in
            base_input.all_sleds(SledFilter::Commissioned)
        {
            if self.create_disks_in_blueprint {
                let _ = builder
                    .sled_add_disks(sled_id, &sled_details.resources)
                    .unwrap();
            }
            if self.create_zones {
                // Add NTP zones. On the first N discretionary sleds, we'll add
                // BoundaryNtp zones. On all other sleds, add InternalNtp zones.
                let is_discretionary = SledFilter::Discretionary
                    .matches_policy(sled_details.policy);
                let will_get_boundary_ntp = is_discretionary
                    && discretionary_ix < self.boundary_ntp_count.0;

                if !will_get_boundary_ntp {
                    let _ = builder
                        .sled_ensure_zone_ntp(
                            sled_id,
                            self.target_release
                                .zone_image_source(ZoneKind::InternalNtp)
                                .expect("obtained InternalNtp image source"),
                        )
                        .unwrap();
                }

                // Create discretionary zones if allowed.
                if is_discretionary {
                    for _ in 0..nexus_count
                        .on(discretionary_ix, discretionary_sled_count)
                    {
                        let external_ip = external_networking_alloc
                            .for_new_nexus()
                            .expect("should have an external IP for Nexus");
                        builder
                            .sled_add_zone_nexus(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::Nexus)
                                    .expect("obtained Nexus image source"),
                                external_ip,
                                initial_blueprint.nexus_generation,
                                &OperatorNexusConfig {
                                    external_tls: false,
                                    external_dns_servers: &[],
                                },
                            )
                            .unwrap();
                    }
                    // Add single-node Clickhouse zone if the policy enables it.
                    if discretionary_ix == 0
                        && clickhouse_policy.mode.single_node_enabled()
                    {
                        builder
                            .sled_add_zone_clickhouse(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::Clickhouse)
                                    .expect("obtained Clickhouse image source"),
                            )
                            .unwrap();
                    }
                    // Add ClickhouseKeeper and ClickhouseServer zones if the
                    // policy enables clustering.
                    if clickhouse_policy.mode.cluster_enabled() {
                        let (target_keepers, target_servers) =
                            match &clickhouse_policy.mode {
                                ClickhouseMode::Both {
                                    target_keepers,
                                    target_servers,
                                }
                                | ClickhouseMode::ClusterOnly {
                                    target_keepers,
                                    target_servers,
                                } => (*target_keepers, *target_servers),
                                ClickhouseMode::SingleNodeOnly => (0, 0),
                            };
                        for _ in 0..ZoneCount(target_keepers.into())
                            .on(discretionary_ix, discretionary_sled_count)
                        {
                            builder
                                .sled_add_zone_clickhouse_keeper(
                                    sled_id,
                                    self.target_release
                                        .zone_image_source(
                                            ZoneKind::ClickhouseKeeper,
                                        )
                                        .expect(
                                            "obtained ClickhouseKeeper image \
                                             source",
                                        ),
                                )
                                .unwrap();
                        }
                        for _ in 0..ZoneCount(target_servers.into())
                            .on(discretionary_ix, discretionary_sled_count)
                        {
                            builder
                                .sled_add_zone_clickhouse_server(
                                    sled_id,
                                    self.target_release
                                        .zone_image_source(
                                            ZoneKind::ClickhouseServer,
                                        )
                                        .expect(
                                            "obtained ClickhouseServer image \
                                             source",
                                        ),
                                )
                                .unwrap();
                        }
                    }
                    let mut internal_dns_subnets =
                        builder.available_internal_dns_subnets().unwrap();
                    for _ in 0..self
                        .internal_dns_count
                        .on(discretionary_ix, discretionary_sled_count)
                    {
                        builder
                            .sled_add_zone_internal_dns(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::InternalDns)
                                    .expect(
                                        "obtained InternalDNS image source",
                                    ),
                                internal_dns_subnets.next().expect(
                                    "sufficient available internal DNS subnets",
                                ),
                            )
                            .unwrap();
                    }
                    for _ in 0..self
                        .external_dns_count
                        .on(discretionary_ix, discretionary_sled_count)
                    {
                        let external_ip = external_networking_alloc
                            .for_new_external_dns()
                            .expect(
                                "should have an external IP for external DNS",
                            );
                        builder
                            .sled_add_zone_external_dns(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::ExternalDns)
                                    .expect(
                                        "obtained ExternalDNS image source",
                                    ),
                                external_ip,
                            )
                            .unwrap();
                    }
                    for _ in 0..self
                        .crucible_pantry_count
                        .on(discretionary_ix, discretionary_sled_count)
                    {
                        builder
                            .sled_add_zone_crucible_pantry(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::CruciblePantry)
                                    .expect(
                                        "obtained CruciblePantry image source",
                                    ),
                            )
                            .unwrap();
                    }
                    for _ in 0..self
                        .oximeter_count
                        .on(discretionary_ix, discretionary_sled_count)
                    {
                        builder
                            .sled_add_zone_oximeter(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::Oximeter)
                                    .expect("obtained Oximeter image source"),
                            )
                            .unwrap();
                    }
                    for _ in 0..self
                        .cockroachdb_count
                        .on(discretionary_ix, discretionary_sled_count)
                    {
                        builder
                            .sled_add_zone_cockroachdb(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::CockroachDb)
                                    .expect(
                                        "obtained CockroachDb image source",
                                    ),
                            )
                            .unwrap();
                    }
                    // Add BoundaryNtp zones on the first N discretionary sleds.
                    if will_get_boundary_ntp {
                        // Use the upstream NTP / DNS values from the
                        // `PlanningInput`'s policy so this stays in sync with
                        // the `SystemDescription` defaults.
                        let networking =
                            base_input.external_service_networking_policy();
                        let ntp_servers =
                            networking.upstream_ntp_servers.clone();
                        let dns_servers =
                            networking.upstream_dns_servers.clone();
                        let domain = networking.upstream_ntp_domain.clone();
                        let external_ip = external_networking_alloc
                            .for_new_boundary_ntp()
                            .expect(
                                "should have an external IP for BoundaryNtp",
                            );
                        builder
                            .sled_add_zone_boundary_ntp(
                                sled_id,
                                self.target_release
                                    .zone_image_source(ZoneKind::BoundaryNtp)
                                    .expect(
                                        "obtained BoundaryNtp image source",
                                    ),
                                external_ip,
                                &UpstreamNtpConfig {
                                    ntp_servers: &ntp_servers,
                                    dns_servers: &dns_servers,
                                    domain: domain.as_deref(),
                                },
                            )
                            .unwrap();
                    }
                    discretionary_ix += 1;
                }

                for pool_name in sled_details.resources.zpools.keys() {
                    let _ = builder
                        .sled_ensure_zone_crucible(
                            sled_id,
                            *pool_name,
                            self.target_release
                                .zone_image_source(ZoneKind::Crucible)
                                .expect("obtained Crucible image source"),
                        )
                        .unwrap();
                }
            }
            builder.sled_ensure_zone_datasets(sled_id).unwrap();

            if let Some(repo) = self.target_release.tuf_repo() {
                // Set the host phase 2 artifact version to Artifact to avoid a
                // noop conversion in the first planning run.
                let host_phase_2_artifact = repo
                    .artifacts
                    .get_only(
                        &OsPhase2Tags { os_variant: OsVariant::Host }.into(),
                    )
                    .unwrap();

                builder
                    .sled_set_host_phase_2(
                        sled_id,
                        BlueprintHostPhase2DesiredSlots {
                            slot_a:
                                BlueprintHostPhase2DesiredContents::Artifact {
                                    version:
                                        BlueprintArtifactVersion::Available {
                                            version: host_phase_2_artifact
                                                .version
                                                .clone(),
                                        },
                                    hash: host_phase_2_artifact.hash,
                                },
                            slot_b:
                                BlueprintHostPhase2DesiredContents::Artifact {
                                    version:
                                        BlueprintArtifactVersion::Available {
                                            version: host_phase_2_artifact
                                                .version
                                                .clone(),
                                        },
                                    hash: host_phase_2_artifact.hash,
                                },
                        },
                    )
                    .expect("sled is present in blueprint");

                let mut artifacts = BTreeSet::new();
                for measurement_artifact in repo
                    .artifacts
                    .get_all(&KnownArtifactTags::MeasurementCorpus)
                {
                    artifacts.insert(BlueprintSingleMeasurement {
                        version: BlueprintArtifactVersion::Available {
                            version: measurement_artifact.version.clone(),
                        },
                        hash: measurement_artifact.hash,
                    });
                }
                builder
                    .sled_set_measurements(
                        sled_id,
                        BlueprintMeasurements::Artifacts {
                            artifacts: BlueprintArtifactMeasurements::new(
                                artifacts,
                            )
                            .expect("should be non-empty"),
                        },
                    )
                    .expect("sled is present in blueprint");
            };
        }

        let blueprint = builder.build(BlueprintSource::Test);

        // Find and set the set of active Nexuses
        let active_nexus_zone_ids: BTreeSet<_> = blueprint
            .in_service_nexus_zones()
            .filter_map(|(_, zone, nexus_zone)| {
                if nexus_zone.nexus_generation == blueprint.nexus_generation {
                    Some(zone.id)
                } else {
                    None
                }
            })
            .collect();
        input_builder.set_active_nexus_zones(active_nexus_zone_ids.clone());
        system.set_active_nexus_zones(active_nexus_zone_ids);

        for sled_cfg in blueprint.sleds.values() {
            for zone in sled_cfg.zones.iter() {
                let service_id = zone.id;
                if let Some(networking) = zone.zone_type.external_networking() {
                    for external_ip in networking.external_ips() {
                        input_builder
                            .add_omicron_zone_external_ip(
                                service_id,
                                external_ip,
                            )
                            .expect("failed to add Omicron zone external IP");
                    }
                    let nic = networking.nic();
                    input_builder
                        .add_omicron_zone_nic(
                            service_id,
                            OmicronZoneNic {
                                // TODO-cleanup use `TypedUuid` everywhere
                                id: VnicUuid::from_untyped_uuid(nic.id),
                                mac: nic.mac,
                                ip: (&nic.ip_config).into(),
                                slot: nic.slot,
                                primary: nic.primary,
                            },
                        )
                        .expect("failed to add Omicron zone NIC");
                }
            }
        }

        for (sled_id, sled_cfg) in &blueprint.sleds {
            let sled_cfg = sled_cfg.clone().into_in_service_sled_config();
            system
                .sled_set_omicron_config_with_timestamp(
                    *sled_id, sled_cfg, self.now,
                )
                .unwrap();
        }

        // We just ensured that a handful of datasets should exist in
        // the blueprint, but they don't yet exist in the SystemDescription.
        //
        // Go back and add them so that the blueprint is consistent with
        // inventory.
        for (sled_id, sled_cfg) in &blueprint.sleds {
            let sled = system.get_sled_mut(*sled_id).unwrap();

            for dataset_config in sled_cfg.datasets.iter() {
                let config = dataset_config.clone().try_into().unwrap();
                sled.add_synthetic_dataset(config);
            }
        }

        if let Some(repo) = self.target_release.tuf_repo() {
            // Set all MGS and host phase 2 versions out of the TUF repo to
            // ensure that the planner is quiesced at the time the initial
            // system is returned.
            let sp_version = repo
                .artifacts
                .filter_tags(|tags| matches!(tags, KnownArtifactTags::Sp(_)))
                .next()
                .unwrap()
                .version
                .clone();
            let rot_a_version = repo
                .artifacts
                .filter_tags(|tags| {
                    matches!(
                        tags,
                        KnownArtifactTags::Rot(RotTags {
                            rot_slot: RotSlot::A,
                            ..
                        })
                    )
                })
                .next()
                .unwrap()
                .version
                .clone();
            let rot_b_version = repo
                .artifacts
                .filter_tags(|tags| {
                    matches!(
                        tags,
                        KnownArtifactTags::Rot(RotTags {
                            rot_slot: RotSlot::B,
                            ..
                        })
                    )
                })
                .next()
                .unwrap()
                .version
                .clone();
            let host_phase_1_hash = repo
                .artifacts
                .get_only(
                    &OsPhase1Tags {
                        os_board: OsBoard::GIMLET,
                        os_variant: OsVariant::Host,
                    }
                    .into(),
                )
                .unwrap()
                .hash;
            let host_phase_2_hash = repo
                .artifacts
                .get_only(&OsPhase2Tags { os_variant: OsVariant::Host }.into())
                .unwrap()
                .hash;

            for sled_id in blueprint.sleds.keys() {
                system
                    .sled_update_sp_versions(
                        *sled_id,
                        Some(sp_version.clone()),
                        Some(ExpectedVersion::Version(sp_version.clone())),
                    )
                    .expect("sled was just added to the system");
                system
                    .sled_update_rot_versions(
                        *sled_id,
                        RotStateOverrides {
                            active_slot_override: None,
                            slot_a_version_override: Some(
                                ExpectedVersion::Version(rot_a_version.clone()),
                            ),
                            slot_b_version_override: Some(
                                ExpectedVersion::Version(rot_b_version.clone()),
                            ),
                            persistent_boot_preference_override: None,
                            pending_persistent_boot_preference_override: None,
                            transient_boot_preference_override: None,
                        },
                    )
                    .expect("sled was just added to the system");

                // TODO-correctness Need to choose gimlet vs cosmo here! Need help
                // from tufaceous to tell us which is which.
                // https://github.com/oxidecomputer/omicron/issues/8777
                system
                    .sled_update_host_phase_1_artifacts(
                        *sled_id,
                        None,
                        Some(host_phase_1_hash),
                        Some(host_phase_1_hash),
                    )
                    .expect("sled was just added to the system");

                // We must set host phase 2 artifacts after sled_set_omicron_config
                // is called, because sled_set_omicron_config resets
                // last_reconciliation state and wipes away host phase 2 artifact
                // hashes.
                system
                    .sled_update_host_phase_2_artifacts(
                        *sled_id,
                        None,
                        Some(host_phase_2_hash),
                        Some(host_phase_2_hash),
                    )
                    .expect("sled was just added to the system");
            }
        }

        let mut builder = system
            .to_collection_builder_with_timestamp(self.now)
            .expect("failed to build collection");
        builder.set_rng(rng.collection_rng);

        // The blueprint evolves separately from the system -- so it's returned
        // as a separate value.
        let example = ExampleSystem {
            system,
            input: input_builder.build(),
            collection: builder.build_with_timestamp(self.now),
            initial_blueprint,
        };
        (example, blueprint)
    }
}

/// Per-sled state.
#[derive(Clone, Debug)]
struct BuilderSledSettings {
    policy: SledPolicy,
    // None means the builder-wide ExampleSystemBuilder::sled_resources applies.
    resources: Option<SimulatedSledResources>,
}

impl Default for BuilderSledSettings {
    fn default() -> Self {
        Self { policy: SledPolicy::provisionable(), resources: None }
    }
}

// A little wrapper to try and avoid having an `on` function which takes 3
// usize parameters.
#[derive(Clone, Copy, Debug)]
struct ZoneCount(pub usize);

impl ZoneCount {
    /// Helper for determining how many instances of a particular zone should be
    /// on a particular sled
    ///
    /// The assumption is that the caller is looping over `0..total_sleds` and
    /// invoking this function for each sled with `sled_id` as the loop index.
    /// This function returns how many instances of this zone should be on the
    /// given sled, assuming the caller wants to distribute all of the instances
    /// (`self.0`) as evenly as possible over all of the sleds (`total_sleds`).
    fn on(self, sled_id: usize, total_sleds: usize) -> usize {
        // Spread instances out as evenly as possible. If there are 5 sleds and 3
        // instances, we want to spread them out as 2, 2, 1.
        let div = self.0 / total_sleds;
        let rem = self.0 % total_sleds;
        div + if sled_id < rem { 1 } else { 0 }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::time::Duration;

    use anyhow::anyhow;
    use chrono::{DateTime, TimeDelta, Utc};
    use hickory_resolver::ResolveErrorKind;
    use hickory_resolver::proto::ProtoErrorKind;
    use iddqd::IdOrdMap;
    use internal_dns_resolver::QorbResolver;
    use internal_dns_resolver::ResolveError;
    use internal_dns_resolver::Resolver;
    use internal_dns_types::names::ServiceName;
    use nexus_types::deployment::BlueprintZoneConfig;
    use nexus_types::deployment::execution::blueprint_internal_dns_config;
    use nexus_types::deployment::execution::overridables;
    use nexus_types::internal_api::params::DnsConfigParams;
    use omicron_common::address::REPO_DEPOT_PORT;
    use omicron_common::address::get_sled_address;
    use omicron_generation_kinds::{Generation, NexusGeneration};
    use omicron_test_utils::dev::test_setup_log;
    use sled_agent_types::inventory::{OmicronZoneConfig, ZoneKind};
    use slog::Logger;
    use slog_error_chain::InlineErrorChain;
    use strum::IntoEnumIterator;
    use transient_dns_server::TransientDnsServer;

    use super::*;

    #[test]
    fn instances_on_examples() {
        assert_eq!(ZoneCount(3).on(0, 5), 1);
        assert_eq!(ZoneCount(3).on(1, 5), 1);
        assert_eq!(ZoneCount(3).on(2, 5), 1);
        assert_eq!(ZoneCount(3).on(3, 5), 0);
        assert_eq!(ZoneCount(3).on(4, 5), 0);

        assert_eq!(ZoneCount(5).on(0, 5), 1);
        assert_eq!(ZoneCount(5).on(1, 5), 1);
        assert_eq!(ZoneCount(5).on(2, 5), 1);
        assert_eq!(ZoneCount(5).on(3, 5), 1);
        assert_eq!(ZoneCount(5).on(4, 5), 1);

        assert_eq!(ZoneCount(7).on(0, 5), 2);
        assert_eq!(ZoneCount(7).on(1, 5), 2);
        assert_eq!(ZoneCount(7).on(2, 5), 1);
        assert_eq!(ZoneCount(6).on(3, 5), 1);
        assert_eq!(ZoneCount(6).on(4, 5), 1);
    }

    #[test]
    fn builder_is_deterministic() {
        static TEST_NAME: &str = "example_builder_is_deterministic";
        let logctx = test_setup_log(TEST_NAME);
        let now = DateTime::UNIX_EPOCH;
        let build = || {
            let rng = ExampleSystemRng::from_seed(TEST_NAME);
            let (example, _) =
                ExampleSystemBuilder::new_with_rng(&logctx.log, rng)
                    .now(now)
                    .build();
            (example.system, example.collection)
        };

        // Nothing in the system or the collection comes from the wall clock,
        // so the same RNG and time build the same ones.
        assert!(build() == build());

        logctx.cleanup_successful();
    }

    /// Builds an example system with the given RNG seed and setters.
    fn build_with(
        log: &Logger,
        seed: &str,
        setters: impl FnOnce(ExampleSystemBuilder) -> ExampleSystemBuilder,
    ) -> (SystemDescription, Collection) {
        let rng = ExampleSystemRng::from_seed(seed);
        let (example, _) =
            setters(ExampleSystemBuilder::new_with_rng(log, rng)).build();
        (example.system, example.collection)
    }

    #[test]
    fn builder_all_zone_types_and_now_are_commutative() {
        static TEST_NAME: &str =
            "builder_all_zone_types_and_now_are_commutative";
        let logctx = test_setup_log(TEST_NAME);
        let now = DateTime::UNIX_EPOCH;

        let now_first = build_with(&logctx.log, TEST_NAME, |b| {
            b.now(now).all_zone_types().unwrap()
        });
        let now_last = build_with(&logctx.log, TEST_NAME, |b| {
            b.all_zone_types().unwrap().now(now)
        });
        assert!(now_first == now_last);

        logctx.cleanup_successful();
    }

    #[test]
    fn builder_clickhouse_policy_and_now_are_commutative() {
        static TEST_NAME: &str =
            "builder_clickhouse_policy_and_now_are_commutative";
        let logctx = test_setup_log(TEST_NAME);
        let now = DateTime::UNIX_EPOCH;
        let policy = ClickhousePolicy {
            version: 1,
            mode: ClickhouseMode::SingleNodeOnly,
            time_created: now + TimeDelta::days(1),
        };

        let now_first = build_with(&logctx.log, TEST_NAME, |b| {
            b.now(now).clickhouse_policy(policy.clone())
        });
        let now_last = build_with(&logctx.log, TEST_NAME, |b| {
            b.clickhouse_policy(policy.clone()).now(now)
        });
        assert!(now_first == now_last);

        logctx.cleanup_successful();
    }

    #[test]
    fn builder_zone_counts() {
        static TEST_NAME: &str = "example_builder_zone_counts";
        let logctx = test_setup_log(TEST_NAME);

        let (example, mut blueprint) =
            ExampleSystemBuilder::new(&logctx.log, TEST_NAME)
                .nsleds(5)
                .nexus_count(6)
                .crucible_pantry_count(5)
                .internal_dns_count(2)
                .unwrap()
                .external_dns_count(10)
                .unwrap()
                .oximeter_count(4)
                .cockroachdb_count(3)
                .boundary_ntp_count(2)
                .clickhouse_policy(ClickhousePolicy {
                    version: 0,
                    mode: ClickhouseMode::Both {
                        target_servers: 3,
                        target_keepers: 4,
                    },
                    time_created: chrono::Utc::now(),
                })
                .build();

        // Define a time_created for consistent output across runs.
        blueprint.time_created = DateTime::<Utc>::UNIX_EPOCH;

        // Check that the system's target counts are set correctly.
        assert_eq!(example.system.target_nexus_zone_count(), 6);
        assert_eq!(example.system.target_internal_dns_zone_count(), 2);
        assert_eq!(example.system.target_crucible_pantry_zone_count(), 5);

        // Check that the right number of zones are present in both the
        // blueprint and in the collection.
        let nexus_zones = blueprint_zones_of_kind(&blueprint, ZoneKind::Nexus);
        assert_eq!(
            nexus_zones.len(),
            6,
            "expected 6 Nexus zones in blueprint, got {}: {:#?}",
            nexus_zones.len(),
            nexus_zones,
        );
        let nexus_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::Nexus,
        );
        assert_eq!(
            nexus_zones.len(),
            6,
            "expected 6 Nexus zones in collection, got {}: {:#?}",
            nexus_zones.len(),
            nexus_zones,
        );

        let internal_dns_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::InternalDns);
        assert_eq!(
            internal_dns_zones.len(),
            2,
            "expected 2 internal DNS zones in blueprint, got {}: {:#?}",
            internal_dns_zones.len(),
            internal_dns_zones,
        );
        let internal_dns_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::InternalDns,
        );
        assert_eq!(
            internal_dns_zones.len(),
            2,
            "expected 2 internal DNS zones in collection, got {}: {:#?}",
            internal_dns_zones.len(),
            internal_dns_zones,
        );

        let external_dns_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::ExternalDns);
        assert_eq!(
            external_dns_zones.len(),
            10,
            "expected 10 external DNS zones in blueprint, got {}: {:#?}",
            external_dns_zones.len(),
            external_dns_zones,
        );
        let external_dns_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::ExternalDns,
        );
        assert_eq!(
            external_dns_zones.len(),
            10,
            "expected 10 external DNS zones in collection, got {}: {:#?}",
            external_dns_zones.len(),
            external_dns_zones,
        );

        let crucible_pantry_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::CruciblePantry);
        assert_eq!(
            crucible_pantry_zones.len(),
            5,
            "expected 5 Crucible pantry zones in blueprint, got {}: {:#?}",
            crucible_pantry_zones.len(),
            crucible_pantry_zones,
        );
        let crucible_pantry_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::CruciblePantry,
        );
        assert_eq!(
            crucible_pantry_zones.len(),
            5,
            "expected 5 Crucible pantry zones in collection, got {}: {:#?}",
            crucible_pantry_zones.len(),
            crucible_pantry_zones,
        );

        let clickhouse_keeper_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::ClickhouseKeeper);
        assert_eq!(
            clickhouse_keeper_zones.len(),
            4,
            "expected 4 ClickhouseKeeper zones in blueprint, got {}: {:#?}",
            clickhouse_keeper_zones.len(),
            clickhouse_keeper_zones,
        );
        let clickhouse_keeper_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::ClickhouseKeeper,
        );
        assert_eq!(
            clickhouse_keeper_zones.len(),
            4,
            "expected 4 ClickhouseKeeper zones in collection, got {}: {:#?}",
            clickhouse_keeper_zones.len(),
            clickhouse_keeper_zones,
        );

        let clickhouse_server_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::ClickhouseServer);
        assert_eq!(
            clickhouse_server_zones.len(),
            3,
            "expected 3 ClickhouseServer zones in blueprint, got {}: {:#?}",
            clickhouse_server_zones.len(),
            clickhouse_server_zones,
        );
        let clickhouse_server_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::ClickhouseServer,
        );
        assert_eq!(
            clickhouse_server_zones.len(),
            3,
            "expected 3 ClickhouseServer zones in collection, got {}: {:#?}",
            clickhouse_server_zones.len(),
            clickhouse_server_zones,
        );

        let oximeter_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::Oximeter);
        assert_eq!(
            oximeter_zones.len(),
            4,
            "expected 4 Oximeter zones in blueprint, got {}: {:#?}",
            oximeter_zones.len(),
            oximeter_zones,
        );
        let oximeter_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::Oximeter,
        );
        assert_eq!(
            oximeter_zones.len(),
            4,
            "expected 4 Oximeter zones in collection, got {}: {:#?}",
            oximeter_zones.len(),
            oximeter_zones,
        );

        let cockroachdb_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::CockroachDb);
        assert_eq!(
            cockroachdb_zones.len(),
            3,
            "expected 3 CockroachDB zones in blueprint, got {}: {:#?}",
            cockroachdb_zones.len(),
            cockroachdb_zones,
        );
        let cockroachdb_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::CockroachDb,
        );
        assert_eq!(
            cockroachdb_zones.len(),
            3,
            "expected 3 CockroachDB zones in collection, got {}: {:#?}",
            cockroachdb_zones.len(),
            cockroachdb_zones,
        );

        let boundary_ntp_zones =
            blueprint_zones_of_kind(&blueprint, ZoneKind::BoundaryNtp);
        assert_eq!(
            boundary_ntp_zones.len(),
            2,
            "expected 2 BoundaryNtp zones in blueprint, got {}: {:#?}",
            boundary_ntp_zones.len(),
            boundary_ntp_zones,
        );
        let boundary_ntp_zones = collection_ledgered_zones_of_kind(
            &example.collection,
            ZoneKind::BoundaryNtp,
        );
        assert_eq!(
            boundary_ntp_zones.len(),
            2,
            "expected 2 BoundaryNtp zones in collection, got {}: {:#?}",
            boundary_ntp_zones.len(),
            boundary_ntp_zones,
        );

        logctx.cleanup_successful();
    }

    #[test]
    fn builder_all_zone_types() {
        static TEST_NAME: &str = "example_builder_all_zone_types";
        let logctx = test_setup_log(TEST_NAME);

        // Build an example system with all supported zone types.
        let (_example, blueprint) =
            ExampleSystemBuilder::new(&logctx.log, TEST_NAME)
                .all_zone_types()
                .unwrap()
                .build();

        // Verify that we deploy every type of zone by iterating all ZoneKind
        // variants and checking that each is represented in the blueprint.
        let mut uncovered_zone_kinds: BTreeSet<ZoneKind> =
            ZoneKind::iter().collect();

        for (_, zone_config) in blueprint.in_service_zones() {
            uncovered_zone_kinds.remove(&zone_config.zone_type.kind());
        }

        assert!(
            uncovered_zone_kinds.is_empty(),
            "the following zone kinds were not found in the blueprint: {:?}",
            uncovered_zone_kinds
        );

        logctx.cleanup_successful();
    }

    /// Test that services set up by the example system are reachable via DNS.
    ///
    /// This test catches issues like #9176, where a too-large DNS response can
    /// cause packet fragmentation and queries to be lost.
    #[tokio::test]
    async fn dns_resolution_works() {
        static TEST_NAME: &str = "dns_resolution_works";
        let logctx = test_setup_log(TEST_NAME);

        // Build a somewhat exaggerated, fully populated system with twice the
        // number of Nexuses as a system in typical use.
        let (example, blueprint) =
            ExampleSystemBuilder::new(&logctx.log, TEST_NAME)
                .nsleds(32)
                .nexus_count(6)
                .cockroachdb_count(5)
                .boundary_ntp_count(2)
                .oximeter_count(1)
                .external_dns_count(5)
                .expect("expected to be able to set external_dns_count")
                .scrimlet_count(2)
                .clickhouse_policy(ClickhousePolicy {
                    version: 0,
                    mode: ClickhouseMode::Both {
                        target_servers: 2,
                        target_keepers: 3,
                    },
                    time_created: chrono::Utc::now(),
                })
                .build();
        let sleds_by_id = blueprint
            .sleds
            .keys()
            .map(|sled_id| {
                let sled_details = example
                    .input
                    .sled_lookup(SledFilter::Commissioned, *sled_id)
                    .unwrap();
                let sled_agent =
                    example.collection.sled_agents.get(sled_id).unwrap_or_else(
                        || panic!("sled {} not found in collection", sled_id),
                    );
                nexus_types::deployment::execution::Sled::new(
                    *sled_id,
                    sled_details.policy,
                    get_sled_address(sled_details.resources.subnet),
                    REPO_DEPOT_PORT,
                    sled_agent.sled_role,
                )
            })
            .collect::<IdOrdMap<_>>();

        let dns_config = blueprint_internal_dns_config(
            &blueprint,
            &sleds_by_id,
            NexusGeneration::new(),
            &overridables::DEFAULT,
        )
        .expect("built DNS configuration");
        eprintln!("DNS config: {dns_config:#?}");
        let params = DnsConfigParams {
            generation: Generation::new().next(),
            serial: 0,
            time_created: Utc::now(),
            zones: vec![dns_config],
        };

        // Initialize a DNS server.
        let dns = TransientDnsServer::new(&logctx.log)
            .await
            .expect("created DNS server");
        dns.initialize_with_config(&logctx.log, &params)
            .await
            .expect("initialized DNS server");

        // Query with the simple DNS resolver.
        {
            let resolver = Resolver::new_from_addrs(
                logctx.log.clone(),
                &dns.dns_server.local_addresses().collect::<Vec<_>>(),
            )
            .expect("created DNS resolver");

            let mut mismatched = BTreeMap::new();
            for (service, expected_result) in service_names_to_query(&blueprint)
            {
                // Large packets can be fragmented which would cause lookups to
                // timeout. Don't query services that we expect to have
                // fragmented packets.
                if expected_result == Err(QueryError::PacketFragmented) {
                    continue;
                }

                eprintln!(
                    "** looking up DNS for {:?} (expected: {:?})",
                    service, expected_result
                );

                let lookup_result =
                    resolver.lookup_all_socket_v6(service).await;
                match (lookup_result, expected_result) {
                    (Ok(addrs), Ok(())) => {
                        if addrs.is_empty() {
                            mismatched.insert(
                                service,
                                anyhow!("no addresses returned"),
                            );
                        }

                        eprintln!("*** lookup successful: {addrs:?}");
                    }
                    (Ok(addrs), Err(e)) => {
                        mismatched.insert(
                            service,
                            anyhow!(
                                "expected Err({e:?}), but got Ok({addrs:?})"
                            ),
                        );
                    }
                    (Err(e), Ok(())) => {
                        mismatched.insert(
                            service,
                            anyhow!(e)
                                .context("expected Ok(()), but got an error"),
                        );
                    }
                    (Err(e), Err(QueryError::NoRecordsFound)) => {
                        // "No records found" is returned as a hickory ProtoError.
                        if let ResolveError::Resolve(resolve_error) = &e {
                            if let ResolveErrorKind::Proto(proto_error) =
                                resolve_error.kind()
                            {
                                if let ProtoErrorKind::NoRecordsFound {
                                    ..
                                } = proto_error.kind()
                                {
                                    // This is the expected error case.
                                    eprintln!(
                                        "*** no records found as expected"
                                    )
                                } else {
                                    mismatched.insert(
                                        service,
                                        anyhow!(
                                            "expected NoRecordsFound error, \
                                             but got a different proto error: {e:?}"
                                        ),
                                    );
                                }
                            } else {
                                mismatched.insert(
                                    service,
                                    anyhow!(
                                        "expected Proto error with NoRecordsFound, \
                                        but got a different resolve error: {e:?}"
                                    ),
                                );
                            }
                        }
                    }
                    (_, Err(QueryError::PacketFragmented)) => {
                        unreachable!("we don't query PacketFragmented")
                    }
                }
            }

            if !mismatched.is_empty() {
                let mut errors = Vec::new();
                for (service, error) in mismatched {
                    errors.push(format!(
                        "{:?}: {}",
                        service,
                        InlineErrorChain::new(error.as_ref())
                    ));
                }
                panic!(
                    "unexpected DNS lookup results for some services:\n{}",
                    errors.join("\n"),
                );
            }
        }

        // Query with the qorb DNS resolver.
        {
            let resolver =
                QorbResolver::new(dns.dns_server.local_addresses().collect());

            // Ensure that service names can be looked up via the qorb resolver.
            let mut services_with_errors = BTreeMap::new();
            for (service, expected_result) in service_names_to_query(&blueprint)
            {
                // We can't really use qorb to query error cases, since those
                // are handled internally by the resolver. Just query the
                // success cases.
                if expected_result.is_err() {
                    continue;
                }

                eprintln!("*** using qorb to look up DNS for {:?}", service);
                let mut srv_resolver = resolver.for_service(service);
                let mut monitor_rx = srv_resolver.monitor();

                // Wait for at least one result to be returned. We don't want to
                // wait forever, so set a reasonable timeout. (15s matches the
                // internal timeout within the simple DNS resolver.)
                let backends = match tokio::time::timeout(
                    Duration::from_secs(15),
                    monitor_rx.wait_for(|backends| !backends.is_empty()),
                )
                .await
                {
                    Ok(Ok(backends)) => backends,
                    Ok(Err(e)) => {
                        services_with_errors.insert(service, anyhow!(e));
                        continue;
                    }
                    Err(e) => {
                        services_with_errors.insert(service, anyhow!(e));
                        continue;
                    }
                };

                eprintln!("*** qorb lookup successful: {:?}", **backends);
            }
        }

        logctx.cleanup_successful();
    }

    /// Returns the list of potential DNS service names in an example system,
    /// along with whether we expect a successful or error response for each of
    /// them.
    fn service_names_to_query(
        blueprint: &Blueprint,
    ) -> BTreeMap<ServiceName, Result<(), QueryError>> {
        let mut out = BTreeMap::new();

        for service in ServiceName::iter() {
            match service {
                // Services that exist in the example system.
                ServiceName::BoundaryNtp
                | ServiceName::Clickhouse
                | ServiceName::ClickhouseAdminKeeper
                | ServiceName::ClickhouseAdminServer
                | ServiceName::ClickhouseAdminSingleServer
                | ServiceName::ClickhouseClusterNative
                | ServiceName::ClickhouseKeeper
                | ServiceName::ClickhouseNative
                | ServiceName::ClickhouseServer
                | ServiceName::Cockroach
                | ServiceName::CruciblePantry
                | ServiceName::ExternalDns
                | ServiceName::InternalDns
                | ServiceName::Nexus
                | ServiceName::NexusLockstep
                | ServiceName::Oximeter
                | ServiceName::OximeterReader
                | ServiceName::RepoDepot
                | ServiceName::ManagementGatewayService
                | ServiceName::Dendrite
                | ServiceName::Mgd
                | ServiceName::Ddm => {
                    out.insert(service, Ok(()));
                }
                // InternalNtp is too large to fit in a single DNS packet and
                // therefore times out, but DNS lookups for it aren't used
                // anywhere. See #9178.
                ServiceName::InternalNtp => {
                    out.insert(service, Err(QueryError::PacketFragmented));
                }
                ServiceName::SledAgent(_) => {
                    // Sled Agent DNS records don't currently exist. (Maybe they
                    // should?)
                    for sled_id in blueprint.sleds() {
                        out.insert(
                            ServiceName::SledAgent(sled_id),
                            Err(QueryError::NoRecordsFound),
                        );
                    }
                }
                ServiceName::Crucible(_) => {
                    // Each Crucible zone should be queryable.
                    for (_, zone) in blueprint.in_service_zones() {
                        if zone.kind() == ZoneKind::Crucible {
                            out.insert(ServiceName::Crucible(zone.id), Ok(()));
                        }
                    }
                }
            }
        }

        out
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum QueryError {
        NoRecordsFound,
        PacketFragmented,
    }

    fn blueprint_zones_of_kind(
        blueprint: &Blueprint,
        kind: ZoneKind,
    ) -> Vec<&BlueprintZoneConfig> {
        blueprint
            .in_service_zones()
            .filter_map(|(_, zone)| {
                (zone.zone_type.kind() == kind).then_some(zone)
            })
            .collect()
    }

    fn collection_ledgered_zones_of_kind(
        collection: &Collection,
        kind: ZoneKind,
    ) -> Vec<&OmicronZoneConfig> {
        collection
            .all_ledgered_omicron_zones()
            .filter(|zone| zone.zone_type.kind() == kind)
            .collect()
    }
}
