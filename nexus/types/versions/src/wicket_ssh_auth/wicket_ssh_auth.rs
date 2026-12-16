// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use chrono::DateTime;
use chrono::Utc;
use omicron_generation_kinds::WicketSshAuthGeneration;
use omicron_uuid_kinds::SledUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Query parameters for selecting a `wicket` SSH auth setting to view
#[derive(
    Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq,
)]
pub struct WicketSshAuthGenerationSelector {
    /// Generation of the `wicket` SSH authentication setting
    ///
    /// If not provided, treated as a request for the latest setting.
    #[schemars(with = "Option<u64>")]
    pub generation: Option<WicketSshAuthGeneration>,
}

/// Description of a `wicket` SSH authentication setting
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub struct WicketSshAuth {
    /// Generation that uniquely identifies this setting
    #[schemars(with = "u64")]
    pub generation: WicketSshAuthGeneration,

    /// Time the setting was created
    pub time_created: DateTime<Utc>,

    /// Human-readable free-form text for this setting
    pub description: String,

    /// The kind of authentication applied to SSH into `wicket`
    pub kind: WicketSshAuthKind,
}

/// All supported kinds of `wicket` SSH authentication
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WicketSshAuthKind {
    /// `wicket` is accessible without any particular key
    Unauthenticated,

    /// `wicket` is only accessible to clients supplying one of the specified
    /// SSH keys
    PublicKeys {
        /// Set of operator-specified keys allowed to access `wicket`
        ///
        /// This set may be empty. If it is empty and `allow_support_keys` is
        /// `false`, no SSH connections to `wicket` will succeed.
        //
        // The limit must be a literal here; a test in `nexus-types`'s
        // `wicket_ssh_auth` module confirms it matches `MAX_OPERATOR_KEYS`,
        // which validation there enforces.
        #[schemars(length(max = 32))]
        authorized_keys: Vec<WicketSshKey>,

        /// Whether to allow the built-in Oxide support keys shipped with the
        /// release to access `wicket`
        ///
        /// This setting only controls the support keys' access to `wicket`;
        /// even if this is false, the support keys can still be used for
        /// general support operations (support access is strictly more powerful
        /// than access to `wicket`; we recommend leaving this set to `true`).
        allow_support_keys: bool,
    },
}

/// A single SSH key that allows access to `wicket`
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub struct WicketSshKey {
    /// The public key
    ///
    /// This is a single line of an OpenSSH `authorized_keys` file. Options are
    /// not allowed. Supported key algorithms are: `ecdsa-sha2-nistp256`,
    /// `ecdsa-sha2-nistp384`, `ecdsa-sha2-nistp521`,
    /// `sk-ssh-ed25519@openssh.com`, `sk-ecdsa-sha2-nistp256@openssh.com`,
    /// `ssh-ed25519`, `ssh-rsa`. RSA keys must be at least 2048 bits (as
    /// recommended by NIST SP 800-78-5).
    //
    // A test in `nexus-types`'s `wicket_ssh_auth` module confirms this list
    // matches `ALLOWED_KEY_ALGS`, which validation there enforces.
    pub public_key: String,

    /// Human-readable free-form text for this key
    ///
    /// This is separate from any comment embedded in the key itself (e.g., the
    /// associated account name).
    pub description: String,
}

/// Specification of how SSH access to `wicket` on the rack technician port is
/// authenticated
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub struct WicketSshAuthCreate {
    /// Human-readable free-form text for this setting
    pub description: String,

    /// The kind of authentication to be applied
    pub kind: WicketSshAuthKind,
}

/// Overall status of `wicket` SSH authentication on this system
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub struct WicketSshAuthStatus {
    /// Generation of the setting that the control plane is trying to apply
    ///
    /// The setting identified by this generation may not yet be in effect; to
    /// confirm the in-effect setting, compare this against the
    /// `effective_generation` field.
    #[schemars(with = "u64")]
    pub target_generation: WicketSshAuthGeneration,

    /// Generation of the setting that is currently in effect
    ///
    /// This should generally match `target_generation`, except when a new
    /// setting has recently been created and is still in the process of being
    /// applied.
    ///
    /// Ignores any sleds that are powered-off otherwise unable to report their
    /// status, so this may falsely report an effective generation based on only
    /// the sleds that are currently available. In cases where a precise answer
    /// is required, inspect the details of `sleds`, which includes the status
    /// of each individual sled (including noting which sleds are currently
    /// unknown).
    #[schemars(with = "u64")]
    pub effective_generation: WicketSshAuthGeneration,

    /// Time at which the status began being collected from each sled
    pub time_collection_started: DateTime<Utc>,

    /// Time at which the status finished being collected from each sled
    pub time_collection_done: DateTime<Utc>,

    /// Detailed status collected from each sled
    pub sleds: Vec<WicketSshAuthStatusSled>,
}

/// Status of `wicket` SSH authentication for a single sled
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub struct WicketSshAuthStatusSled {
    /// ID of this sled
    #[schemars(with = "Uuid")]
    pub sled_id: SledUuid,

    /// The generation that the control plane has configured for this sled
    ///
    /// This generation may be behind the target generation if the control plane
    /// has not yet acted on a recently-created `wicket` SSH setting.
    #[schemars(with = "u64")]
    pub configured_generation: WicketSshAuthGeneration,

    /// The status collected from the sled
    pub latest: WicketSshAuthStatusSledLatest,
}

/// Status of `wicket` SSH authentication collected from a single sled
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WicketSshAuthStatusSledLatest {
    /// Status could not be collected from this sled
    Unknown,

    /// Status collected from this sled
    Known {
        /// The generation that this sled has written to its internal storage
        ///
        /// This generation will be applied to `wicket` if this sled were to
        /// reboot while attached to a switch. It may be behind the
        /// `configured_generation` of this sled if the control plane has not
        /// yet distributed the configured generation.
        ///
        /// If not present, this sled has not yet persisted any configuration.
        #[schemars(with = "Option<u64>")]
        persisted_generation: Option<WicketSshAuthGeneration>,

        /// Status of the switch zone on this sled
        switch_zone_status: WicketSshAuthSwitchZoneStatus,
    },
}

/// Status of `wicket`'s SSH auth settings in a sled's switch zone, if it has
/// one
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WicketSshAuthSwitchZoneStatus {
    /// This sled has no active switch zone
    NoSwitchZone,

    /// This sled has an active switch zone
    SwitchZone {
        /// The current auth generation setting in effect in this sled's switch
        /// zone
        ///
        /// This generation may be behind the `persisted_generation` generation
        /// of this sled if the sled started the switch zone with an older
        /// generation and has not yet successfully reconfigured it with the
        /// newer generation.
        #[schemars(with = "u64")]
        effective_generation: WicketSshAuthGeneration,

        /// If the most recent attempt to apply a new generation failed,
        /// contains the error
        last_error: Option<String>,
    },
}
