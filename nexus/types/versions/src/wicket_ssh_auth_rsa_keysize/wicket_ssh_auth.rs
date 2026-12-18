// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use crate::v2026_12_02_01::wicket_ssh_auth as v2026_12_02_01;
use chrono::DateTime;
use chrono::Utc;
use omicron_generation_kinds::WicketSshAuthGeneration;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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

impl From<WicketSshAuth> for v2026_12_02_01::WicketSshAuth {
    fn from(value: WicketSshAuth) -> Self {
        let WicketSshAuth { generation, time_created, description, kind } =
            value;
        Self { generation, time_created, description, kind: kind.into() }
    }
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

impl From<v2026_12_02_01::WicketSshAuthKind> for WicketSshAuthKind {
    fn from(value: v2026_12_02_01::WicketSshAuthKind) -> Self {
        match value {
            v2026_12_02_01::WicketSshAuthKind::Unauthenticated => {
                Self::Unauthenticated
            }
            v2026_12_02_01::WicketSshAuthKind::PublicKeys {
                authorized_keys,
                allow_support_keys,
            } => Self::PublicKeys {
                authorized_keys: authorized_keys
                    .into_iter()
                    .map(From::from)
                    .collect(),
                allow_support_keys,
            },
        }
    }
}

impl From<WicketSshAuthKind> for v2026_12_02_01::WicketSshAuthKind {
    fn from(value: WicketSshAuthKind) -> Self {
        match value {
            WicketSshAuthKind::Unauthenticated => Self::Unauthenticated,
            WicketSshAuthKind::PublicKeys {
                authorized_keys,
                allow_support_keys,
            } => Self::PublicKeys {
                authorized_keys: authorized_keys
                    .into_iter()
                    .map(From::from)
                    .collect(),
                allow_support_keys,
            },
        }
    }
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

impl From<v2026_12_02_01::WicketSshKey> for WicketSshKey {
    fn from(value: v2026_12_02_01::WicketSshKey) -> Self {
        let v2026_12_02_01::WicketSshKey { public_key, description } = value;
        Self { public_key, description }
    }
}

impl From<WicketSshKey> for v2026_12_02_01::WicketSshKey {
    fn from(value: WicketSshKey) -> Self {
        let WicketSshKey { public_key, description } = value;
        Self { public_key, description }
    }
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

impl From<v2026_12_02_01::WicketSshAuthCreate> for WicketSshAuthCreate {
    fn from(value: v2026_12_02_01::WicketSshAuthCreate) -> Self {
        let v2026_12_02_01::WicketSshAuthCreate { description, kind } = value;
        Self { description, kind: kind.into() }
    }
}
