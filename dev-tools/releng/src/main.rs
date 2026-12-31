// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

mod brussels;
mod cmd;
mod helios;
mod hubris;
mod job;
mod omicron_src;
mod tuf;
mod tuf_v2;

use std::collections::BTreeMap;
use std::fmt::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use camino::Utf8Path;
use camino::Utf8PathBuf;
use chrono::Utc;
use clap::Parser;
use dev_tools_common::XtaskConfig;
use dev_tools_common::verify_executable_libraries;
use fs_err::tokio as fs;
use omicron_pins::Pins;
use omicron_zone_package::config::Config;
use omicron_zone_package::config::PackageName;
use omicron_zone_package::package::PackageSource;
use reqwest::header::ACCEPT;
use reqwest::header::LINK;
use semver::Version;
use slog::Drain;
use slog::Logger;
use slog::debug;
use slog::error;
use slog::info;
use slog::warn;
use slog_term::FullFormat;
use slog_term::TermDecorator;
use tokio::sync::Semaphore;
use tufaceous_artifact::OsVariant;

use crate::cmd::Command;
use crate::job::Jobs;

const RETRY_ATTEMPTS: usize = 3;

#[derive(Debug, Clone, Copy)]
enum InstallMethod {
    /// Unpack the tarball to `/opt/oxide/<service-name>`, and install
    /// `pkg/manifest.xml` (if it exists) to
    /// `/lib/svc/manifest/site/<service-name>.xml`.
    Install,
    /// Copy the tarball to `/opt/oxide/<service-name>.tar.gz`.
    Bundle,
}

/// Packages to install or bundle in the host OS image.
const HOST_IMAGE_PACKAGES: [(&PackageName, InstallMethod); 8] = [
    (&PackageName::new_const("mg-ddm-gz"), InstallMethod::Install),
    (&PackageName::new_const("omicron-sled-agent"), InstallMethod::Install),
    (&PackageName::new_const("overlay"), InstallMethod::Bundle),
    (&PackageName::new_const("oxlog"), InstallMethod::Install),
    (&PackageName::new_const("propolis-server"), InstallMethod::Bundle),
    (&PackageName::new_const("pumpkind-gz"), InstallMethod::Install),
    (&PackageName::new_const("crucible-utils"), InstallMethod::Install),
    (&PackageName::new_const("switch-asic"), InstallMethod::Bundle),
];
/// Packages to install or bundle in the recovery (trampoline) OS image.
const RECOVERY_IMAGE_PACKAGES: [(&PackageName, InstallMethod); 2] = [
    (&PackageName::new_const("installinator"), InstallMethod::Install),
    (&PackageName::new_const("mg-ddm-gz"), InstallMethod::Install),
];
const TUF_PACKAGES: [&PackageName; 12] = [
    &PackageName::new_const("clickhouse_keeper"),
    &PackageName::new_const("clickhouse_server"),
    &PackageName::new_const("clickhouse"),
    &PackageName::new_const("cockroachdb"),
    &PackageName::new_const("crucible-pantry-zone"),
    &PackageName::new_const("crucible-zone"),
    &PackageName::new_const("external-dns"),
    &PackageName::new_const("internal-dns"),
    &PackageName::new_const("nexus"),
    &PackageName::new_const("ntp"),
    &PackageName::new_const("oximeter"),
    &PackageName::new_const("probe"),
];
/// The softnpu packaging of dendrite that includes dpd rust and p4 code
/// compiled for softnpu.
const SOFTNPU_DENDRITE: PackageName =
    PackageName::new_const("dendrite-softnpu");
const SOFTNPU_DENDRITE_TARGET_NAME: &str = "extra/dendrite-softnpu.tar.gz";
/// The `target.preset` in package-manifest.toml that includes it.
const SOFTNPU_PRESET: &str = "voxel";

const HELIOS_PKGREPO: &str = "https://pkg.oxide.computer/helios/3/dev/";
const HELIOS_REPO: &str = "https://github.com/oxidecomputer/helios.git";
const GITHUB_API: &str = "https://api.github.com";

static WORKSPACE_DIR: LazyLock<Utf8PathBuf> = LazyLock::new(|| {
    // $CARGO_MANIFEST_DIR is at `.../omicron/dev-tools/releng`
    let mut dir =
        Utf8PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect(
            "$CARGO_MANIFEST_DIR is not set; run this via `cargo xtask releng`",
        ));
    dir.pop();
    dir.pop();
    dir
});

/// Run the Oxide release engineering process and produce a TUF repo that can be
/// used to update a rack.
///
/// For more information, see `docs/releng.adoc` in the Omicron repository.
///
/// Note that `--host-dataset` and `--recovery-dataset` must be set to different
/// values to build the two OS images in parallel. This is strongly recommended.
#[derive(Parser)]
#[command(name = "cargo xtask releng", bin_name = "cargo xtask releng")]
struct Args {
    /// ZFS dataset to use for `helios-build` when building the host image
    #[clap(long, default_value_t = Self::default_dataset("host"))]
    host_dataset: String,

    /// ZFS dataset to use for `helios-build` when building the recovery
    /// (trampoline) image
    #[clap(long, default_value_t = Self::default_dataset("recovery"))]
    recovery_dataset: String,

    /// Path to a Helios repository checkout (default: "helios" in the same
    /// directory as "omicron")
    #[clap(long, default_value_t = Self::default_helios_dir())]
    helios_dir: Utf8PathBuf,

    /// Ignore the current HEAD of the Helios repository checkout
    #[clap(long)]
    ignore_helios_origin: bool,

    /// Output dir for TUF repo and log files
    #[clap(long, default_value_t = Self::default_output_dir())]
    output_dir: Utf8PathBuf,

    /// Path to the directory containing the rustup proxy `bin/cargo` (usually
    /// set by Cargo)
    #[clap(long, env = "CARGO_HOME")]
    cargo_home: Option<Utf8PathBuf>,

    /// Path to the git binary
    #[clap(long, env = "GIT", default_value = "git")]
    git_bin: Utf8PathBuf,

    /// Path to a pre-built omicron-package binary (skips building if set)
    #[clap(long, env = "OMICRON_PACKAGE")]
    omicron_package_bin: Option<Utf8PathBuf>,

    /// Build the helios OS image from local sources.
    #[clap(long)]
    helios_local: bool,

    /// Extra manifest to be merged with the rest of the repo
    #[clap(long)]
    extra_manifest: Option<Utf8PathBuf>,

    /// Extra helios origin to be passed along to helios-build
    #[clap(long)]
    extra_origin: Option<String>,

    /// Create and use an `omicron-ci-incorporation` package during the image
    /// build. The incorporation can then be reused during branching to pin
    /// packages in the image to the same version.
    ///
    /// This option does nothing if the `[helios]` table is present in
    /// tools/pins.toml.
    #[clap(long, conflicts_with("helios_local"))]
    mkincorp: bool,

    /// Verify binaries against the dynamic library linking rules in
    /// .cargo/xtask.toml.
    ///
    /// This is run in CI.
    #[clap(long)]
    verify_debug_libraries: bool,
}

impl Args {
    fn default_dataset(name: &str) -> String {
        format!(
            "rpool/images/{}/{}",
            std::env::var("LOGNAME").expect("$LOGNAME is not set"),
            name
        )
    }

    fn default_helios_dir() -> Utf8PathBuf {
        WORKSPACE_DIR
            .parent()
            .expect("omicron is presumably not cloned at /")
            .join("helios")
    }

    fn default_output_dir() -> Utf8PathBuf {
        WORKSPACE_DIR.join("out/releng")
    }
}

struct OpteDetails {
    version: String,
    r#override: Option<OpteOverride>,
    /// A package at `tools/opte.p5p`, e.g. a local build.
    local_p5p: Option<Utf8PathBuf>,
}

/// Get a file from the public repo at the provided commit.
async fn file_at_commit(
    client: &reqwest::Client,
    owner: &str,
    repo: &str,
    sha: &str,
    path: &str,
) -> Result<String> {
    client
        .get(format!("{GITHUB_API}/repos/{owner}/{repo}/contents/{path}"))
        .query(&[("ref", sha)])
        .header(ACCEPT, "application/vnd.github.raw")
        .send()
        .await
        .with_context(|| format!("fetching {path} from repo {repo}"))?
        .error_for_status()?
        .text()
        .await
        .context("converting GitHub response to text")
}

/// Get the number of commits in the repo from the provided commit backwards.
async fn get_commit_count(
    client: &reqwest::Client,
    owner: &str,
    repo: &str,
    sha: &str,
) -> Result<Option<u64>> {
    let resp = client
        .get(format!("{GITHUB_API}/repos/{owner}/{repo}/commits"))
        .query(&[("sha", sha), ("per_page", "1")])
        .header(ACCEPT, "application/vnd.github+json")
        .send()
        .await
        .with_context(|| format!("fetching commit count from repo {repo}"))?
        .error_for_status()?;

    // If there's no link to follow, then there's just a single commit.
    let Some(link) = resp.headers().get(LINK) else {
        return Ok(Some(1));
    };

    // We have a link to follow, which looks like this:
    //
    // `<...&page=2>; rel="next", <...&page=530>; rel="last"`
    let count = link.to_str().ok().and_then(parse_commit_count_from_link);
    Ok(count)
}

fn parse_commit_count_from_link(link: &str) -> Option<u64> {
    link.rsplit(',')
        .next()
        // Pull out the URL itself, <https://...>
        .and_then(|last| last.split(';').next())
        // Then remove the <>
        .map(|url| url.trim().trim_start_matches('<').trim_end_matches('>'))
        // Parse into a URL
        .and_then(|url| reqwest::Url::parse(url).ok())
        // Find the `page=` query parameter
        .and_then(|url| {
            url.query_pairs()
                .find(|(k, _)| k == "page")
                .map(|(_, v)| v.into_owned())
        })
        // And parse it to a commit count.
        .and_then(|n| n.parse().ok())
}

fn parse_major_version_string(line: &str) -> Option<u64> {
    let suffix = line.strip_prefix("pub const MAJOR_VERSION: u64 = ")?;
    suffix.trim().strip_suffix(";")?.trim().parse().ok()
}

fn parse_api_version_string(line: &str) -> Option<u64> {
    let suffix = line.strip_prefix("pub const API_VERSION: u64 = ")?;
    suffix.trim().strip_suffix(";")?.trim().parse().ok()
}

async fn fetch_opte_override_version(
    commit: &str,
    client: &reqwest::Client,
) -> Result<String> {
    const OWNER: &str = "oxidecomputer";
    const REPO: &str = "opte";
    const LIB_FILE: &str = "crates/opte-api/src/lib.rs";
    let contents =
        file_at_commit(client, OWNER, REPO, commit, LIB_FILE).await?;
    let major_version: u64 = contents
        .lines()
        .find_map(parse_major_version_string)
        .context("looking for OPTE MAJOR_VERSION in source file")?;
    let api_version: u64 = contents
        .lines()
        .find_map(parse_api_version_string)
        .context("looking for OPTE API_VERSION in source file")?;
    let n_commits = get_commit_count(client, OWNER, REPO, commit)
        .await
        .context("getting OPTE commit count")?
        .context("extracting LINK header from GitHub response")?;
    Ok(format!("{major_version}.{api_version}.{n_commits}"))
}

async fn fetch_opte_details(
    logger: &Logger,
    client: &reqwest::Client,
) -> Result<OpteDetails> {
    // If there is an OPTE package at tools/opte.p5p, use it and ignore
    // tools/opte_version and tools/opte_version_override. This is how to build
    // the OS images with a local OPTE.
    let local_p5p = WORKSPACE_DIR.join("tools/opte.p5p");
    if local_p5p.exists() {
        let version = Command::new("pkg")
            .args(["list", "-H", "-o", "release", "-n", "-g"])
            .arg(&local_p5p)
            .arg("pkg://helios/driver/network/opte")
            .ensure_stdout(logger)
            .await?
            .trim()
            .to_string();
        warn!(logger, "using OPTE {version} from {local_p5p}, not the pin");
        return Ok(OpteDetails {
            version,
            r#override: None,
            local_p5p: Some(local_p5p),
        });
    }

    // Parse tools/opte_version_override for OPTE_COMMIT. When set, we
    // download the override p5p from buildomat and use it as a package
    // source during image build instead of the helios pkg repo version.
    let override_ = parse_opte_version_override(
        &WORKSPACE_DIR.join("tools/opte_version_override"),
    )
    .await?;

    // If we have an override, get the version from GitHub, otherwise use the
    // file in the repo.
    let version = if let Some(ov) = &override_ {
        info!(logger, "OPTE override active: commit={}", ov.commit);
        fetch_opte_override_version(&ov.commit, client).await?
    } else {
        fs::read_to_string(WORKSPACE_DIR.join("tools/opte_version"))
            .await?
            .trim()
            .to_string()
    };
    Ok(OpteDetails { version, r#override: override_, local_p5p: None })
}

#[expect(
    clippy::disallowed_macros,
    reason = "this is a dev-tool, and avoiding a dependency on \
     `omicron-runtime` helps minimize compile time."
)]
#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let decorator = TermDecorator::new().build();
    let drain = FullFormat::new(decorator).build().fuse();
    let drain = slog_async::Async::new(drain).build().fuse();
    let logger = Logger::root(drain, slog::o!());

    // Change the working directory to the workspace root.
    debug!(logger, "changing working directory to {}", *WORKSPACE_DIR);
    std::env::set_current_dir(&*WORKSPACE_DIR)
        .context("failed to change working directory to workspace root")?;

    // Determine the target directory.
    let metadata = cargo_metadata::MetadataCommand::new()
        .no_deps()
        .exec()
        .context("failed to get cargo metadata")?;
    let target_dir = metadata.target_directory;

    // We build everything in Omicron with $CARGO, but we need to use the rustup
    // proxy for Cargo when outside Omicron.
    let rustup_cargo = match &args.cargo_home {
        Some(path) => path.join("bin/cargo"),
        None => Utf8PathBuf::from("cargo"),
    };
    // `var_os` here is deliberate: if CARGO is set to a non-UTF-8 path we
    // shouldn't do something confusing as a fallback.
    let cargo = match std::env::var_os("CARGO") {
        Some(path) => Utf8PathBuf::try_from(std::path::PathBuf::from(path))
            .context("$CARGO is not valid UTF-8")?,
        None => rustup_cargo.clone(),
    };

    // Read pins.toml.
    let pins = omicron_pins::Pins::read_from_dir(&metadata.workspace_root)?;

    let threads = std::thread::available_parallelism()
        .context("couldn't get available parallelism")?
        .into();
    let permits = Arc::new(Semaphore::new(threads));

    let commit = Command::new(&args.git_bin)
        .args(["rev-parse", "HEAD"])
        .ensure_stdout(&logger)
        .await?
        .trim()
        .to_owned();

    let version = generate_version(&pins, &commit)?;
    info!(logger, "version: {}", version);

    let xtask_config: Arc<XtaskConfig> = Arc::new(
        toml::from_str(
            &fs::read_to_string(WORKSPACE_DIR.join(".cargo/xtask.toml"))
                .await?,
        )
        .context("failed to parse .cargo/xtask.toml")?,
    );
    let manifest = Arc::new(omicron_zone_package::config::parse_manifest(
        &fs::read_to_string(WORKSPACE_DIR.join("package-manifest.toml"))
            .await?,
    )?);
    let client = reqwest::ClientBuilder::new()
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(120))
        .tcp_keepalive(Duration::from_secs(60))
        .user_agent("omicron-releng")
        .build()
        .context("failed to build reqwest client")?;

    // Get the details about the OPTE package we're building.
    //
    // We need to specify an actual version for the packaging machinery, but
    // also respect the OPTE override commit, which might refer to a different
    // version. If so, fetch that from GitHub and use its version instead of the
    // one in our version file.
    let opte_details = fetch_opte_details(&logger, &client).await?;

    // PREFLIGHT ==============================================================
    let mut preflight_ok = true;

    for package in HOST_IMAGE_PACKAGES
        .into_iter()
        .chain(RECOVERY_IMAGE_PACKAGES)
        .map(|(package, _)| package)
        .chain(TUF_PACKAGES)
        // XXX(dendrite#355)
        // This is a bit of a hack to get the softnpu dendrite package into
        // the tuf repo. It will go away when dendrite #355 is sorted as then
        // we'll be in a one-build-multiple-asic model for dpd.
        .chain([&SOFTNPU_DENDRITE])
    {
        if !manifest.packages.contains_key(package) {
            error!(
                logger,
                "package {} to be shipped in the TUF repo \
                is not listed in the package manifest",
                package
            );
            preflight_ok = false;
        }
    }

    // Ensure the Helios checkout exists. If the directory exists and is
    // non-empty, check that the commit is correct.
    let helios_commit = if args.helios_dir.exists()
        && fs::read_dir(&args.helios_dir).await?.next_entry().await?.is_some()
    {
        let helios_commit = git_resolve_commit(
            &args.git_bin,
            &args.helios_dir,
            "HEAD",
            &logger,
        )
        .await?;
        if !args.ignore_helios_origin {
            if let Some(helios) = &pins.helios {
                if helios_commit != helios.commit {
                    error!(
                        logger,
                        "helios checkout at {0} is not at pinned commit {1}; \
                        checkout the correct commit, or run omicron-releng \
                        with --ignore-helios-origin or --helios-dir",
                        shell_words::quote(args.helios_dir.as_str()),
                        shell_words::quote(&helios.commit),
                    );
                    preflight_ok = false;
                }
            } else {
                // check that our helios clone is up to date
                let stdout = Command::new(&args.git_bin)
                    .args(["ls-remote", "--exit-code", HELIOS_REPO, "HEAD"])
                    .ensure_stdout(&logger)
                    .await?;
                let upstream_commit = stdout
                    .lines()
                    .find_map(|line| match line.split_once('\t') {
                        Some((commit, "HEAD")) => Some(commit),
                        _ => None,
                    })
                    .with_context(|| {
                        format!("remote {HELIOS_REPO} did not list HEAD")
                    })?;
                if helios_commit != upstream_commit {
                    error!(
                        logger,
                        "helios checkout at {0} is out-of-date; run \
                        `git pull -C {0}`, or run omicron-releng with \
                        --ignore-helios-origin or --helios-dir",
                        shell_words::quote(args.helios_dir.as_str())
                    );
                    preflight_ok = false;
                }
            }
        }
        helios_commit
    } else {
        info!(logger, "cloning helios to {}", args.helios_dir);
        Command::new(&args.git_bin)
            .args(["clone", HELIOS_REPO])
            .arg(&args.helios_dir)
            .ensure_success(&logger)
            .await?;
        if let Some(helios) = &pins.helios {
            info!(
                logger,
                "checking out {} to {}", args.helios_dir, helios.commit,
            );
            Command::new(&args.git_bin)
                .arg("-C")
                .arg(&args.helios_dir)
                .args(["checkout", &helios.commit])
                .ensure_success(&logger)
                .await?;
            helios.commit.clone()
        } else {
            git_resolve_commit(&args.git_bin, &args.helios_dir, "HEAD", &logger)
                .await?
        }
    };

    // Check that the omicron1 brand is installed
    if !Command::new("pkg")
        .args(["verify", "-q", "/system/zones/brand/omicron1/tools"])
        .is_success(&logger)
        .await?
    {
        error!(
            logger,
            "the omicron1 brand is not installed; install it with \
            `pfexec pkg install /system/zones/brand/omicron1/tools`"
        );
        preflight_ok = false;
    }

    // Check that the datasets for helios-image to use exist
    for (dataset, option) in [
        (&args.host_dataset, "--host-dataset"),
        (&args.recovery_dataset, "--recovery-dataset"),
    ] {
        if !Command::new("zfs")
            .arg("list")
            .arg(dataset)
            .is_success(&logger)
            .await?
        {
            error!(
                logger,
                "the dataset {0} does not exist; run `pfexec zfs create \
                -p {0}`, or specify a different one with {1}",
                shell_words::quote(dataset),
                option
            );
            preflight_ok = false;
        }
    }

    // Check that the local console assets match the pinned console version and
    // were generated against the current nexus external API version. The
    // console routinely lags the API on main, so a mismatch is only fatal on
    // release branches (identified by the presence of a helios pin in
    // tools/pins.toml); on other branches it is logged as a warning.
    if let Err(err) = check_console_assets(&logger).await {
        if pins.helios.is_some() {
            error!(logger, "console asset check failed: {err:#}");
            preflight_ok = false;
        } else {
            warn!(
                logger,
                "console asset check failed (not fatal outside a \
                release branch): {err:#}"
            );
        }
    }

    if !preflight_ok {
        bail!("some preflight checks failed");
    }

    fs::create_dir_all(&args.output_dir).await?;

    // DEFINE JOBS ============================================================
    let editor_v2 = tuf_v2::SharedEditor::new(version.clone())?;
    let tempdir = camino_tempfile::tempdir()
        .context("failed to create temporary directory")?;
    let mut jobs = Jobs::new(&logger, permits.clone(), &args.output_dir);

    jobs.push_command(
        "helios-setup",
        Command::new("ptime")
            .args(["-m", "gmake", "setup"])
            .current_dir(&args.helios_dir)
            // ?!?!
            // somehow, the Makefile does not see a new `$(PWD)` without this.
            .env("PWD", &args.helios_dir)
            // Setting `BUILD_OS` to no makes setup skip repositories we don't
            // need for building the OS itself (we are just building an image
            // from an already-built OS).
            .env("BUILD_OS", "no")
            .env_remove("CARGO")
            .env_remove("RUSTUP_TOOLCHAIN"),
    );

    // Record the commit of helios.git and everything helios-setup cloned
    {
        let git_bin = args.git_bin.clone();
        let output_dir = args.output_dir.clone();
        let helios_dir = args.helios_dir.clone();
        let logger = logger.clone();
        jobs.push("helios-record", async move {
            let projects_dir = helios_dir.join("projects");
            let mut projects = BTreeMap::new();
            let mut read_dir = fs::read_dir(&projects_dir).await?;
            while let Some(entry) = read_dir.next_entry().await? {
                let name =
                    Utf8PathBuf::try_from(PathBuf::from(entry.file_name()))?;
                let commit = git_resolve_commit(
                    &git_bin,
                    &projects_dir.join(&name),
                    "HEAD",
                    &logger,
                )
                .await?;
                projects.insert(name, commit);
            }

            let json = format!(
                "{:#}\n",
                serde_json::json!({
                    "helios": helios_commit,
                    "projects": projects,
                })
            );
            fs::write(output_dir.join("helios.json"), json).await?;
            Ok(())
        })
        .after("helios-setup");
    }

    let omicron_package = if let Some(path) = &args.omicron_package_bin {
        // omicron-package is provided, so don't build it.
        jobs.push("omicron-package", std::future::ready(Ok(())));
        path.clone()
    } else {
        jobs.push_command(
            "omicron-package",
            Command::new("ptime").args([
                "-m",
                cargo.as_str(),
                "build",
                "--locked",
                "--release",
                "--bin",
                "omicron-package",
            ]),
        );
        target_dir.join("release/omicron-package")
    };

    // Generate `omicron-package stamp` jobs for a list of packages as a nested
    // `Jobs`. Returns the selector for the outer job.
    //
    // (This could be a function but the resulting function would have too many
    // confusable arguments.)
    macro_rules! stamp_packages {
        ($name:expr, $target:expr, $packages:expr) => {{
            let mut stamp_jobs =
                Jobs::new(&logger, permits.clone(), &args.output_dir);
            for package in $packages {
                stamp_jobs.push_command(
                    format!("stamp-{}", package),
                    Command::new(&omicron_package)
                        .args([
                            "--target",
                            $target.as_str(),
                            "--artifacts",
                            $target.artifacts_path(&args).as_str(),
                            "stamp",
                            package.as_str(),
                            &version.to_string(),
                        ])
                        .env_remove("CARGO_MANIFEST_DIR"),
                );
            }
            jobs.push($name, stamp_jobs.run_all())
        }};
    }

    let incorp_version = format!("{}.0.0.0", version.major);
    if args.mkincorp {
        let action = if let Some(helios) = &pins.helios {
            helios::Action::Passthru { version: helios.incorporation.clone() }
        } else {
            helios::Action::Generate { version: incorp_version.clone() }
        };
        helios::push_incorporation_jobs(
            &mut jobs,
            &logger,
            &args.output_dir,
            action,
        )
        .await?;
    } else {
        jobs.push("helios-incorp", std::future::ready(Ok(())));
    }

    for target in [Target::Host, Target::Recovery] {
        let artifacts_path = target.artifacts_path(&args);

        // omicron-package target create
        jobs.push_command(
            format!("{}-target", target),
            Command::new(&omicron_package)
                .args([
                    "--target",
                    target.as_str(),
                    "--artifacts",
                    artifacts_path.as_str(),
                    "target",
                    "create",
                    "--preset",
                    target.as_str(),
                ])
                // Note: Do not override the preset by adding arguments like
                // `-m`/`--machine` here, or anywhere else in the releng
                // tooling! All release targets must be configured entirely via
                // the `target.preset` table in `package-manifest.toml`.
                .env_remove("CARGO_MANIFEST_DIR"),
        )
        .after("omicron-package");

        // omicron-package package
        jobs.push_command(
            format!("{}-package", target),
            Command::new(&omicron_package)
                .args([
                    "--target",
                    target.as_str(),
                    "--artifacts",
                    artifacts_path.as_str(),
                    "package",
                ])
                .env_remove("CARGO_MANIFEST_DIR"),
        )
        .after(format!("{}-target", target));

        // verify libraries built by omicron-package
        jobs.push(
            format!("{}-libraries", target),
            target.verify_libraries(
                xtask_config.clone(),
                manifest.clone(),
                target_dir.clone(),
            ),
        )
        .after(format!("{}-package", target));

        // omicron-package stamp
        stamp_packages!(
            format!("{}-stamp", target),
            target,
            target.proto_package_names()
        )
        .after(format!("{}-package", target));

        // [build proto dir, to be overlaid into disk image]
        let proto_dir = tempdir.path().join("proto").join(target.as_str());
        jobs.push(
            format!("{}-proto", target),
            build_proto_area(
                artifacts_path,
                proto_dir.clone(),
                target.proto_packages(),
                manifest.clone(),
            ),
        )
        .after(format!("{}-stamp", target));

        // The ${os_short_commit} token will be expanded by `helios-build`
        let image_name = format!(
            "{} {}/${{os_short_commit}} {}",
            target.image_prefix(),
            commit.chars().take(7).collect::<String>(),
            Utc::now().format("%Y-%m-%d %H:%M")
        );
        let output_dir = args.output_dir.join(format!("os-{}", target));
        let mut image_cmd = Command::new("ptime")
            .arg("-m")
            .arg(args.helios_dir.join("helios-build"))
            .arg("experiment-image")
            .arg("-o") // output directory for image
            .arg(&output_dir)
            .arg("-F") // pass extra image builder features
            .arg(format!("optever={}", opte_details.version))
            .arg("-P") // include all files from extra proto area
            .arg(proto_dir.join("root"))
            .arg("-N") // image name
            .arg(image_name)
            .arg("-s") // tempdir name suffix
            .arg(target.as_str())
            .args(target.image_build_args())
            .current_dir(&args.helios_dir)
            .env(
                "IMAGE_DATASET",
                match target {
                    Target::Host => &args.host_dataset,
                    Target::Recovery => &args.recovery_dataset,
                },
            )
            .env_remove("CARGO")
            .env_remove("RUSTUP_TOOLCHAIN");

        if let Some(extra_origin) = &args.extra_origin {
            image_cmd = image_cmd
                .arg("-p")
                .arg(format!("{}={extra_origin}", helios::PUBLISHER));
        }

        if let Some(helios) = &pins.helios {
            image_cmd = image_cmd.arg("-F").arg(format!(
                "extra_packages+=/{}@{}",
                helios::INCORP_NAME,
                helios.incorporation
            ));
        } else if args.mkincorp {
            image_cmd = image_cmd
                .arg("-F")
                .arg(format!(
                    "extra_packages+=/{}@{incorp_version}",
                    helios::INCORP_NAME
                ))
                .arg("-p")
                .arg(format!(
                    "{}=file://{}",
                    helios::PUBLISHER,
                    args.output_dir
                        .canonicalize_utf8()
                        .with_context(|| format!(
                            "failed to canonicalize {}",
                            args.output_dir
                        ))?
                        .join(helios::ARCHIVE_PATH)
                ));
        }

        if !args.helios_local {
            image_cmd = image_cmd
                .arg("-p") // use an external package repository
                .arg(format!("helios={HELIOS_PKGREPO}"))
        }

        // When OPTE_COMMIT is set, download the override p5p from buildomat
        // and add it as a package source for the image build.
        if let Some(ov) = &opte_details.r#override {
            let p5p_path = tempdir.path().join(format!("opte-{target}.p5p"));
            jobs.push(
                format!("{target}-opte-p5p"),
                download_opte_p5p(&logger, &client, &ov.commit, &p5p_path),
            );

            // The OPTE CI p5p publishes under the "helios" publisher, so
            // this adds it as an extra origin alongside the incorporation
            // and the helios pkg repo.
            image_cmd =
                image_cmd.arg("-p").arg(format!("helios=file://{p5p_path}"));
        }
        if let Some(p5p_path) = &opte_details.local_p5p {
            image_cmd =
                image_cmd.arg("-p").arg(format!("helios=file://{p5p_path}"));
        }

        let image_job_name = format!("{target}-image");
        let image_job = jobs
            .push_command(&image_job_name, image_cmd)
            .after("helios-setup")
            .after("helios-incorp")
            .after(format!("{target}-proto"));

        if opte_details.r#override.is_some() {
            image_job.after(format!("{target}-opte-p5p"));
        }

        let editor = editor_v2.clone();
        jobs.push(format!("tuf-v2-{target}"), async move {
            let os_variant = match target {
                Target::Host => OsVariant::Host,
                Target::Recovery => OsVariant::Recovery,
            };
            editor.add_os_image_dir(os_variant, output_dir).await
        })
        .after(image_job_name);
    }
    // Build the recovery target after we build the host target (and have
    // finished verifying its binaries). Only one of these will build at a time
    // since Cargo locks its target directory; since host-package and host-image
    // both take longer than their recovery counterparts, this should be the
    // fastest option to go first.
    jobs.select("recovery-package").after("host-libraries");
    if args.host_dataset == args.recovery_dataset {
        // If the datasets are the same, we can't parallelize these.
        jobs.select("recovery-image").after("host-image");
    }

    // Set up /root/.profile in the host OS image.
    jobs.push(
        "host-profile",
        host_add_root_profile(tempdir.path().join("proto/host/root/root")),
    )
    .after("host-proto");
    jobs.select("host-image").after("host-profile");

    stamp_packages!("tuf-stamp", Target::Host, TUF_PACKAGES)
        .after("host-stamp")
        .after("recovery-stamp");
    {
        let editor = editor_v2.clone();
        let manifest = manifest.clone();
        jobs.push("tuf-v2-zones", async move {
            let stamped_dir = crate::WORKSPACE_DIR.join("out/versioned");
            for package_name in TUF_PACKAGES {
                let path = stamped_dir.join(format!("{}.tar.gz", package_name));
                // Rename to the file name we actually want in the repo; this
                // is load-bearing for getting the right file name into the
                // Installinator document.
                let package = manifest
                    .packages
                    .get(package_name)
                    .expect("checked in preflight");
                let correct_path = stamped_dir
                    .join(format!("{}.tar.gz", package.service_name));
                if path != correct_path {
                    fs::copy(&path, &correct_path).await?;
                }
                editor.add_zone_image(correct_path).await?;
            }
            Ok(())
        })
        .after("tuf-stamp");
    }

    // XXX(dendrite#355)
    // Fetch the dendrite-softnpu omicron package and add it to
    //   extra/dendrite-softnpu.tar.gz
    {
        let artifacts_path = Target::Host.artifacts_path(&args);
        let softnpu_package = |subcommand: &[&str]| {
            Command::new(&omicron_package)
                .args([
                    "--target",
                    "softnpu",
                    "--artifacts",
                    artifacts_path.as_str(),
                ])
                .args(subcommand)
                .env_remove("CARGO_MANIFEST_DIR")
        };

        // Set the omicron-package target to build softnpu images
        jobs.push_command(
            "softnpu-target",
            softnpu_package(&["target", "create", "--preset", SOFTNPU_PRESET]),
        )
        .after("omicron-package");
        // softnpu-target and host-target both update out/target/active. Ensure
        // they cannot run at the same time.
        jobs.select("host-target").after("softnpu-target");

        // Fetch the dendrite-softnpu package
        jobs.push_command(
            "softnpu-package",
            softnpu_package(&["package", "--only", SOFTNPU_DENDRITE.as_str()]),
        )
        .after("softnpu-target");

        // Add the package to extra/dendrite-softnpu.tar.gz in the tuf repo.
        let editor = editor_v2.clone();
        let path = artifacts_path.join(format!("{SOFTNPU_DENDRITE}.tar.gz"));
        jobs.push("tuf-v2-softnpu", async move {
            editor.add_extra_target(SOFTNPU_DENDRITE_TARGET_NAME, path).await
        })
        .after("softnpu-package");
    }

    // Add the few omicron source files voxel needs to extra/omicron-src.tar so
    // it does not rely on a download outside the TUF repo.
    {
        let editor = editor_v2.clone();
        let path = args.output_dir.join("omicron-src.tar");
        jobs.push("tuf-v2-omicron-src", async move {
            omicron_src::write_tar(&WORKSPACE_DIR, &path)?;
            editor.add_extra_target(omicron_src::TARGET_NAME, path).await
        });
    }

    if args.verify_debug_libraries {
        // Run `cargo xtask verify-libraries`. This builds *all* binaries in
        // the workspace in debug mode and verifies them against the rules in
        // .cargo/xtask.toml.
        //
        // This does not directly contribute to building or verifying the TUF
        // repo and is hence optional; this check runs in CI beause we want to
        // ensure that if you build a debug binary, you can copy it onto a test
        // rack without unexpected dependencies, and it lives here because we
        // are essentially using unused CPU while waiting for the OS images to
        // build. (Adding this to other jobs would make them take longer but not
        // save this job any time.)
        jobs.push_command(
            "verify-libraries",
            Command::new(&cargo).args(["xtask", "verify-libraries"]),
        )
        .after("host-libraries")
        .after("recovery-libraries");
    }

    for env in hubris::Environment::ALL {
        jobs.push(
            format!("hubris-{}", env.short_name),
            hubris::fetch_hubris_artifacts(
                logger.clone(),
                env,
                client.clone(),
                args.output_dir.clone(),
                editor_v2.clone(),
            ),
        );
    }

    jobs.push(
        "hubris-sp",
        brussels::fetch_hubris(
            logger.clone(),
            client.clone(),
            WORKSPACE_DIR.join("tools/brussels/hubris-sp.sigstore.json"),
            args.output_dir.join("hubris-sp"),
            editor_v2.clone(),
        ),
    );

    jobs.push(
        "tuf-repo",
        tuf::build_tuf_repo(
            logger.clone(),
            args.output_dir.clone(),
            version,
            manifest,
            args.extra_manifest,
            threads,
        ),
    )
    .after("tuf-stamp")
    .after("host-image")
    .after("recovery-image")
    .after("hubris-staging")
    .after("hubris-production")
    .after("hubris-sp");

    jobs.push(
        "tuf-v2-repo",
        tuf_v2::build_tuf_repo(
            logger.clone(),
            args.output_dir.clone(),
            editor_v2,
            threads,
        ),
    )
    .after("tuf-v2-host")
    .after("tuf-v2-recovery")
    .after("tuf-v2-zones")
    .after("tuf-v2-softnpu")
    .after("tuf-v2-omicron-src")
    .after("hubris-staging")
    .after("hubris-production")
    .after("hubris-sp");

    // RUN JOBS ===============================================================
    let start = Instant::now();
    jobs.run_all().await?;
    info!(
        logger,
        "all jobs completed in {:?}",
        Instant::now().saturating_duration_since(start)
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum Target {
    Host,
    Recovery,
}

impl Target {
    fn as_str(self) -> &'static str {
        match self {
            Target::Host => "host",
            Target::Recovery => "recovery",
        }
    }

    fn artifacts_path(self, args: &Args) -> Utf8PathBuf {
        match self {
            Target::Host => WORKSPACE_DIR.join("out"),
            Target::Recovery => {
                args.output_dir.join(format!("artifacts-{}", self))
            }
        }
    }

    fn proto_packages(
        self,
    ) -> &'static [(&'static PackageName, InstallMethod)] {
        match self {
            Target::Host => &HOST_IMAGE_PACKAGES,
            Target::Recovery => &RECOVERY_IMAGE_PACKAGES,
        }
    }

    fn proto_package_names(self) -> impl Iterator<Item = &'static PackageName> {
        self.proto_packages().iter().map(|(name, _)| *name)
    }

    fn image_prefix(self) -> &'static str {
        match self {
            Target::Host => "ci",
            Target::Recovery => "recovery",
        }
    }

    fn image_build_args(self) -> &'static [&'static str] {
        match self {
            Target::Host => &[
                "-B", // include omicron1 brand
            ],
            Target::Recovery => &[
                "-R", // recovery image
            ],
        }
    }

    async fn verify_libraries(
        self,
        xtask_config: Arc<XtaskConfig>,
        package_manifest: Arc<Config>,
        target_dir: Utf8PathBuf,
    ) -> Result<()> {
        // `verify_executable_libraries` uses std::process::Command, so run this
        // in a blocking task.
        tokio::task::spawn_blocking(move || {
            let preset_name =
                self.as_str().parse().context("could not parse preset name")?;
            let preset = package_manifest
                .target
                .presets
                .get(&preset_name)
                .with_context(|| {
                    format!("preset {preset_name} not found in config")
                })?;
            let mut errors = BTreeMap::new();
            for package in package_manifest.packages_to_build(preset).0.values()
            {
                let PackageSource::Local { rust: Some(p), .. } =
                    &package.source
                else {
                    continue;
                };
                let dir = if p.release { "release" } else { "debug" };
                let dir = target_dir.join(dir);
                for bin in &p.binary_names {
                    verify_executable_libraries(
                        &xtask_config,
                        &dir.join(bin),
                        &mut errors,
                    )
                    .with_context(|| {
                        format!("failed to verify libraries for {bin}")
                    })?;
                }
            }
            ensure!(
                errors.is_empty(),
                "Found library issues:\n{concat}",
                concat = errors
                    .iter()
                    .flat_map(|(bin, es)| es.iter().map(move |e| (bin, e)))
                    .map(|(bin, e)| format!("- {bin}: {e}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            Ok(())
        })
        .await?
    }
}

impl std::fmt::Display for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

async fn build_proto_area(
    mut package_dir: Utf8PathBuf,
    proto_dir: Utf8PathBuf,
    packages: &'static [(&'static PackageName, InstallMethod)],
    manifest: Arc<Config>,
) -> Result<()> {
    let opt_oxide = proto_dir.join("root/opt/oxide");
    let manifest_site = proto_dir.join("root/lib/svc/manifest/site");
    fs::create_dir_all(&opt_oxide).await?;

    // use the stamped packages
    package_dir.push("versioned");

    for &(package_name, method) in packages {
        let package =
            manifest.packages.get(package_name).expect("checked in preflight");
        match method {
            InstallMethod::Install => {
                let path = opt_oxide.join(package.service_name.as_str());
                fs::create_dir(&path).await?;

                let cloned_path = path.clone();
                let cloned_package_dir = package_dir.to_owned();
                tokio::task::spawn_blocking(move || -> Result<()> {
                    let mut archive = tar::Archive::new(fs_err::File::open(
                        cloned_package_dir
                            .join(package_name.as_str())
                            .with_extension("tar"),
                    )?);
                    archive.unpack(cloned_path).with_context(|| {
                        format!("failed to extract {}.tar.gz", package_name)
                    })?;
                    Ok(())
                })
                .await??;

                let smf_manifest = path.join("pkg").join("manifest.xml");
                if smf_manifest.exists() {
                    fs::create_dir_all(&manifest_site).await?;
                    fs::rename(
                        smf_manifest,
                        manifest_site
                            .join(package.service_name.as_str())
                            .with_extension("xml"),
                    )
                    .await?;
                }
            }
            InstallMethod::Bundle => {
                fs::copy(
                    package_dir.join(format!("{}.tar.gz", package_name)),
                    opt_oxide.join(format!("{}.tar.gz", package.service_name)),
                )
                .await?;
            }
        }
    }

    Ok(())
}

/// Parsed contents of `tools/opte_version_override` when an override is active.
struct OpteOverride {
    commit: String,
}

/// Parse `tools/opte_version_override` for `OPTE_COMMIT`. Returns `None` if
/// `OPTE_COMMIT` is unset or empty. Errors if more than one non-comment
/// `OPTE_COMMIT=` assignment is present, since a stale line above the active
/// one would otherwise win silently.
async fn parse_opte_version_override(
    path: &Utf8PathBuf,
) -> Result<Option<OpteOverride>> {
    let contents = fs::read_to_string(path)
        .await
        .context("failed to read tools/opte_version_override")?;

    let assignments: Vec<&str> = contents
        .lines()
        .filter_map(|line| line.trim().strip_prefix("OPTE_COMMIT="))
        .map(|val| val.trim_matches(|c| c == '"' || c == '\''))
        .collect();

    if assignments.len() > 1 {
        bail!(
            "tools/opte_version_override contains {} OPTE_COMMIT \
             assignments (expected at most 1)",
            assignments.len()
        );
    }

    Ok(assignments
        .into_iter()
        .find(|val| !val.is_empty())
        .map(|commit| OpteOverride { commit: commit.to_string() }))
}

const OPTE_BUILDOMAT_BASE: &str =
    "https://buildomat.eng.oxide.computer/public/file/oxidecomputer/opte";

/// Download the OPTE override p5p archive from buildomat.
fn download_opte_p5p(
    logger: &Logger,
    client: &reqwest::Client,
    commit: &str,
    dest: &Utf8PathBuf,
) -> impl Future<Output = Result<()>> + Send + 'static {
    let logger = logger.clone();
    let client = client.clone();
    let commit = commit.to_string();
    let dest = dest.clone();
    async move {
        let url = format!("{OPTE_BUILDOMAT_BASE}/repo/{commit}/opte.p5p");
        info!(logger, "downloading OPTE override p5p from {url}");
        for attempt in 1..=RETRY_ATTEMPTS {
            let result = async {
                let response =
                    client.get(&url).send().await?.error_for_status()?;
                let bytes = response.bytes().await?;
                fs::write(&dest, &bytes).await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;

            match result {
                Ok(()) => {
                    info!(logger, "downloaded OPTE p5p to {dest}");
                    return Ok(());
                }
                Err(err) => {
                    if attempt == RETRY_ATTEMPTS {
                        return Err(err).with_context(|| {
                            format!("failed to download OPTE p5p from {url}")
                        });
                    }
                    info!(
                        logger,
                        "retrying OPTE p5p download (attempt {attempt})"
                    );
                }
            }
        }

        bail!("failed to download OPTE p5p after {RETRY_ATTEMPTS} attempts")
    }
}

async fn host_add_root_profile(host_proto_root: Utf8PathBuf) -> Result<()> {
    fs::create_dir_all(&host_proto_root).await?;
    fs::write(
        host_proto_root.join(".profile"),
        "# Add opteadm, ddadm, oxlog to PATH\n\
        export PATH=$PATH:/opt/oxide/opte/bin:/opt/oxide/mg-ddm:/opt/oxide/oxlog\n",
    ).await?;
    Ok(())
}

fn generate_version(pins: &Pins, commit: &str) -> Result<Version> {
    const PADDED_WIDTH: usize = 8;

    let mut version = pins.system_version.clone();
    // Differentiate between CI and local builds. We use `0.word` as the
    // prerelease field because it comes before `alpha`.
    version.pre =
        if std::env::var_os("CI").is_some() { "0.ci" } else { "0.local" }
            .parse()?;
    // Set the build metadata to the current commit hash.
    let mut build = String::with_capacity(14);
    build.push_str("git");
    build.extend(commit.chars().take(11));
    version.build = build.parse()?;

    // Verify that this version can fit in the database. Nexus converts SemVer
    // to a zero-padded version in order to use lexicographic sorting in the
    // database, and the database column is limited to 64 Unicode code points.
    ensure!(
        version.major.to_string().len() <= PADDED_WIDTH
            && version.major.to_string().len() <= PADDED_WIDTH
            && version.major.to_string().len() <= PADDED_WIDTH,
        "major, minor, and patch versions may not be longer than {PADDED_WIDTH} digits"
    );
    let mut version_str = format!(
        "{:0>0PADDED_WIDTH$}.{:0>0PADDED_WIDTH$}.{:0>0PADDED_WIDTH$}",
        version.major, version.minor, version.patch,
    );
    if !version.pre.is_empty() {
        write!(version_str, "-{}", version.pre).unwrap();
    }
    if !version.build.is_empty() {
        write!(version_str, "+{}", version.build).unwrap();
    }
    // Avoid bothering with "what does Cockroach mean by Unicode code points"
    // and just assume the version is entirely ASCII.
    ensure!(version_str.is_ascii(), "{version_str} is not ASCII");
    // This becomes 128 in R24, but we still need to support uploading to older
    // versions for a bit.
    ensure!(version_str.len() <= 64, "{version_str} is longer than 64 bytes");

    Ok(version)
}

/// Check that the local console assets match the pinned console version and
/// were built against the current nexus external API version.
async fn check_console_assets(logger: &Logger) -> Result<()> {
    let console_version_path = WORKSPACE_DIR.join("tools/console_version");
    let console_version = fs::read_to_string(&console_version_path).await?;
    let pinned_commit = console_version
        .lines()
        .find_map(|line| {
            line.trim().strip_prefix("COMMIT=\"")?.strip_suffix('"')
        })
        .with_context(|| {
            format!("failed to parse COMMIT from {console_version_path}")
        })?;

    // The console records its source commit in a top-level `VERSION` file in
    // its asset tarball, which `cargo xtask download console` has already
    // unpacked into `out/console-assets`.
    let assets_dir = WORKSPACE_DIR.join("out/console-assets");
    let asset_commit = fs::read_to_string(assets_dir.join("VERSION"))
        .await
        .context("run `cargo xtask download console` to fetch console assets")?
        .trim()
        .to_owned();

    if asset_commit != pinned_commit {
        bail!(
            "the console assets in out/console-assets were built from \
            commit {asset_commit}, but tools/console_version pins \
            {pinned_commit}; run `cargo xtask download console`"
        );
    }
    info!(
        logger,
        "console assets match pinned console commit ({pinned_commit})"
    );

    // The current API version is the `info.version` field of the spec
    // `nexus-latest.json` points to.
    let spec_path = WORKSPACE_DIR.join("openapi/nexus/nexus-latest.json");
    let spec: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&spec_path).await?)
            .with_context(|| format!("failed to parse {spec_path}"))?;
    let nexus_version = spec
        .pointer("/info/version")
        .and_then(serde_json::Value::as_str)
        .with_context(|| {
            format!("failed to read info.version from {spec_path}")
        })?;

    // The console records its API version next to the source commit.
    let console_api_version =
        fs::read_to_string(assets_dir.join("API_VERSION"))
            .await?
            .trim()
            .to_owned();

    if console_api_version != nexus_version {
        bail!(
            "the console assets in out/console-assets were generated \
            against API version {console_api_version}, but the current nexus \
            API version is {nexus_version}; the console needs a client \
            regen and tools/console_version needs a bump"
        );
    }
    info!(
        logger,
        "console client API version matches nexus API version \
        ({nexus_version})"
    );
    Ok(())
}

async fn git_resolve_commit(
    git_bin: &Utf8Path,
    repo: &Utf8Path,
    what: &str,
    logger: &Logger,
) -> Result<String> {
    Ok(Command::new(git_bin)
        .args(["-C", repo.as_str(), "rev-parse", "--verify"])
        .arg(format!("{what}^{{commit}}"))
        .ensure_stdout(&logger)
        .await?
        .trim()
        .to_owned())
}

#[cfg(test)]
mod test {
    use super::*;

    /// The response we get from the current master branch of OPTE as of 13 Nov
    /// 2026. Run
    ///
    /// ```text
    /// GET
    /// /repos/oxidecomputer/opte/commits?sha=8e4ceedb27d58a82b7b8e99231c494f44d103f15&per_page=1:
    /// ```
    ///
    /// to see what this returns.
    const LINK: &str = "<https://api.github.com/repositories/394728713/commits?sha=8e4ceedb27d58a82b7b8e99231c494f44d103
  f15&per_page=1&page=2>; rel=\"next\", <https://api.github.com/repositories/394728713/commits?sha=8e4ceedb27d58a82b7b
  8e99231c494f44d103f15&per_page=1&page=529>; rel=\"last\"";
    const EXPECTED_COMMIT_COUNT: u64 = 529;

    #[test]
    fn extract_correct_opte_commit_count() {
        let n_commits = parse_commit_count_from_link(LINK).unwrap();
        assert_eq!(
            n_commits, EXPECTED_COMMIT_COUNT,
            "Parsed incorrect OPTE commit from GitHub response"
        );
    }

    /// The expected format of the MAJOR_VERSION line in OPTE.
    const MAJOR_VERSION_LINE: &str = "pub const MAJOR_VERSION: u64 = 0;";
    const EXPECTED_MAJOR_VERSION: u64 = 0;

    #[test]
    fn extract_correct_opte_major_version() {
        let version = parse_major_version_string(MAJOR_VERSION_LINE).unwrap();
        assert_eq!(
            version, EXPECTED_MAJOR_VERSION,
            "Parsed incorrect OPTE major version from line"
        );
    }

    /// The expected format of the API_VERSION line in OPTE.
    const API_VERSION_LINE: &str = "pub const API_VERSION: u64 = 46;";
    const EXPECTED_API_VERSION: u64 = 46;

    #[test]
    fn extract_correct_opte_api_version() {
        let version = parse_api_version_string(API_VERSION_LINE).unwrap();
        assert_eq!(
            version, EXPECTED_API_VERSION,
            "Parsed incorrect OPTE API version from line"
        );
    }

    #[tokio::test]
    #[ignore = "requires github access, which might be rate-limited and flaky"]
    async fn extract_correct_opte_version_from_commit_sha() {
        // This is `master` as of 13 Nov 2026.
        const SHA: &str = "8e4ceedb27d58a82b7b8e99231c494f44d103f15";
        let expected_version =
            format!("0.{EXPECTED_API_VERSION}.{EXPECTED_COMMIT_COUNT}");
        let client = reqwest::ClientBuilder::new()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(120))
            .tcp_keepalive(Duration::from_secs(60))
            .user_agent("omicron-releng")
            .build()
            .expect("failed to build reqwest client");
        let version = fetch_opte_override_version(SHA, &client).await.unwrap();
        assert_eq!(
            version, expected_version,
            "Didn't get correct OPTE version from SHA"
        );
    }
}
