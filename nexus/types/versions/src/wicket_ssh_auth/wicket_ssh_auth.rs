// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use anyhow::Context;
use anyhow::anyhow;
use anyhow::bail;
use chrono::DateTime;
use chrono::Utc;
use omicron_common::api::external::Error;
use omicron_generation_kinds::WicketSshAuthGeneration;
use omicron_uuid_kinds::SledUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use slog_error_chain::InlineErrorChain;
use ssh_key::AuthorizedKeys;
use std::collections::BTreeSet;
use uuid::Uuid;

/// Unique identifier for a `wicket` SSH authentication setting
#[derive(
    Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq,
)]
pub struct WicketSshAuthPath {
    /// Generation of the `wicket` SSH authentication setting
    #[schemars(with = "u64")]
    pub generation: WicketSshAuthGeneration,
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
        authorized_keys: Vec<WicketSshKey>,

        /// Whether to allow the built-in support keys shipped with the release
        /// access to `wicket`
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
    /// This is a single line of an SSH `authorized_keys` file.
    pub key: String,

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
    pub kind: WicketSshAuthKindCreate,
}

/// All supported kinds of `wicket` SSH authentication
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WicketSshAuthKindCreate {
    /// `wicket` is accessible without any particular key
    Unauthenticated,

    /// `wicket` is only accessible to clients supplying one of the specified
    /// SSH keys
    PublicKeys {
        /// Set of operator-specified keys allowed to access `wicket`
        ///
        /// This set may be empty. If it is empty and `allow_support_keys` is
        /// `false`, no SSH connections to `wicket` will succeed.
        authorized_keys: WicketSshAuthKeysCreate,

        /// Whether to allow the built-in support keys shipped with the release
        /// access to `wicket`
        ///
        /// This setting only controls the support keys' access to `wicket`;
        /// even if this is false, the support keys can still be used for
        /// general support operations (support access is strictly more powerful
        /// than access to `wicket`; we recommend leaving this set to `true`).
        allow_support_keys: bool,
    },
}

// We don't expect operators to supply very many `wicket` SSH keys, and other
// parts of the system implicitly assume that (e.g., copying the entire set of
// keys to every sled's `OmicronSledConfig`); enforce some "unreasonably high"
// bound just to avoid any unexpected surprises.
//
// The baked-in support keys do _not_ count against this number; those are
// appended by sled-agent based only on the `allow_support_keys` boolean it
// receives.
//
// This must be kept in sync with the `#[schemars(length(max = ...))]` on
// `WicketSshAuthKeysCreate` below (which is required to be a literal); a test
// confirms they match.
const MAX_OPERATOR_KEYS: usize = 32;

/// Set of operator-specified keys allowed to access `wicket`
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(try_from = "Vec<WicketSshKeyCreate>", into = "Vec<WicketSshKeyCreate>")]
pub struct WicketSshAuthKeysCreate(
    #[schemars(length(max = 32))] pub(crate) Vec<WicketSshKeyCreate>,
);

impl From<WicketSshAuthKeysCreate> for Vec<WicketSshKeyCreate> {
    fn from(value: WicketSshAuthKeysCreate) -> Self {
        value.0
    }
}

impl TryFrom<Vec<WicketSshKeyCreate>> for WicketSshAuthKeysCreate {
    type Error = Error;

    fn try_from(keys: Vec<WicketSshKeyCreate>) -> Result<Self, Self::Error> {
        const ERROR_LABEL: &str = "WicketSshAuthKeys";

        // Enforce upper bound.
        if keys.len() > MAX_OPERATOR_KEYS {
            return Err(Error::invalid_value(
                ERROR_LABEL,
                format!(
                    "too many keys ({}); limit is {MAX_OPERATOR_KEYS}",
                    keys.len()
                ),
            ));
        }

        // Reject any duplicate keys. (These will cause primary key conflicts in
        // the db.)
        let mut unique_keys = BTreeSet::new();
        for k in &keys {
            if !unique_keys.insert(k.key.as_str()) {
                return Err(Error::invalid_value(
                    ERROR_LABEL,
                    format!(
                        "wicket SSH key request contains duplicate key: {:?}",
                        k.key.as_str(),
                    ),
                ));
            }
        }

        Ok(Self(keys))
    }
}

/// A single SSH key that allows access to `wicket`
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
pub struct WicketSshKeyCreate {
    /// The public key
    pub key: WicketSshAuthorizedKey,

    /// Human-readable free-form text for this key
    pub description: String,
}

/// SSH key eligible to access `wicket`
///
/// This is a single line of an OpenSSH `authorized_keys` file. Options are not
/// allowed. Supported key algorithms are: `ecdsa-sha2-nistp256`,
/// `ecdsa-sha2-nistp384`, `ecdsa-sha2-nistp521`, `sk-ssh-ed25519@openssh.com`,
/// `sk-ecdsa-sha2-nistp256@openssh.com`, `ssh-ed25519`, `ssh-rsa`.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(into = "String", try_from = "String")]
pub struct WicketSshAuthorizedKey(String);

impl WicketSshAuthorizedKey {
    // A (gross) test ensures this list matches the doc comment on
    // `WicketSshKey`. If you're updating this list in a new API version, ensure
    // you update both places and copy over the test!
    //
    // This list matches the currently-supported algorithms listed by `sshd` at
    // the time of writing (R24).
    const ALLOWED_KEY_ALGS: &[ssh_key::Algorithm] = &[
        ssh_key::Algorithm::Ecdsa { curve: ssh_key::EcdsaCurve::NistP256 },
        ssh_key::Algorithm::Ecdsa { curve: ssh_key::EcdsaCurve::NistP384 },
        ssh_key::Algorithm::Ecdsa { curve: ssh_key::EcdsaCurve::NistP521 },
        ssh_key::Algorithm::Rsa { hash: None },
        ssh_key::Algorithm::SkEd25519,
        ssh_key::Algorithm::SkEcdsaSha2NistP256,
        ssh_key::Algorithm::Ed25519,
    ];

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl From<WicketSshAuthorizedKey> for String {
    fn from(value: WicketSshAuthorizedKey) -> Self {
        value.0
    }
}

impl TryFrom<String> for WicketSshAuthorizedKey {
    // Errors from this conversion get stringified by serde, which only calls
    // `.to_string()` on the error. This will lose the error chain, so we do our
    // own splatting of the full error chain here. Yuck.
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        fn real_impl(value: String) -> anyhow::Result<WicketSshAuthorizedKey> {
            let mut parsed_keys = AuthorizedKeys::new(&value);
            let parsed_key = parsed_keys
                .next()
                .ok_or_else(|| anyhow!("SSH key cannot be empty"))?
                .with_context(|| format!("failed to parse key {value:?}"))?;

            // Validation:
            // * only one key per entry
            // * no authorized_keys options
            // * algorithm is allowed
            if parsed_keys.next().is_some() {
                bail!("SSH key string contains multiple keys: {value:?}");
            }
            if !parsed_key.config_opts().is_empty() {
                bail!("SSH key contains options (none allowed): {value:?}");
            }
            let algorithm = parsed_key.public_key().algorithm();
            if !WicketSshAuthorizedKey::ALLOWED_KEY_ALGS.contains(&algorithm) {
                bail!(
                    "SSH key algorithm `{algorithm}` not supported: \
                     must be one of {}",
                    WicketSshAuthorizedKey::ALLOWED_KEY_ALGS
                        .iter()
                        .map(|k| k.as_str())
                        .collect::<Vec<_>>()
                        .join(",")
                );
            }

            // serialize the parsed key; this will strip out anything that the
            // parser discarded (e.g., leading `#` comment lines)
            let key_only =
                parsed_key.public_key().to_openssh().with_context(|| {
                    format!("failed to serialize {value:?} in OpenSSH format")
                })?;
            Ok(WicketSshAuthorizedKey(key_only))
        }

        real_impl(value).map_err(|e| InlineErrorChain::new(&*e).to_string())
    }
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

    /// Generation of the setting that is in currently in effect
    ///
    /// This should generally match `target_generation`, except when a new
    /// setting has recently been created and is still in the process of being
    /// applied.
    ///
    /// Ignores any powered-off or unavailable sleds. If that matters (e.g.,
    /// you're going to physically swap sleds), the `sleds` field contains the
    /// full details for every sled.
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
    /// This generation may be behind the overall system generation if the
    /// control plane has not yet acted on a recently-created `wicket` SSH
    /// setting.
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::fs;
    use std::io;
    use std::io::BufRead;

    fn read_test_authorized_key_file(
        path: &str,
    ) -> anyhow::Result<Vec<String>> {
        let f = fs::File::open(path)
            .with_context(|| format!("failed to open {path}"))?;
        io::BufReader::new(f)
            .lines()
            .filter_map(|line| {
                let line = match line {
                    Ok(line) => line,
                    Err(err) => {
                        return Some(Err(anyhow!(
                            "failed reading {path}: {err}"
                        )));
                    }
                };
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    None
                } else {
                    Some(Ok(line.to_string()))
                }
            })
            .collect()
    }

    fn sample_keys_all_allowed_algorithms() -> Vec<String> {
        read_test_authorized_key_file(
            "tests/input/allowed_wicket_authorized_keys",
        )
        .expect("read test input file")
    }

    fn sample_keys_disallowed_algorithms() -> Vec<String> {
        read_test_authorized_key_file(
            "tests/input/disallowed_wicket_authorized_keys",
        )
        .expect("read test input file")
    }

    #[test]
    fn test_authorized_key_accepts_all_allowed_algorithms() {
        let samples = sample_keys_all_allowed_algorithms();

        let mut seen = BTreeSet::new();
        for sample in &samples {
            let key = WicketSshAuthorizedKey::try_from(sample.to_string())
                .unwrap_or_else(|e| panic!("rejected {sample:?}: {e}"));
            assert_eq!(key.as_str(), sample);
            // Record the algorithm.
            seen.insert(sample.split_once(' ').unwrap().0);
        }

        // If this fails, `ALLOWED_KEY_ALGS` gained an algorithm with no
        // sample key in this test.
        let expected = WicketSshAuthorizedKey::ALLOWED_KEY_ALGS
            .iter()
            .map(|k| k.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(seen, expected);
    }

    #[test]
    fn test_authorized_key_rejects_allowed_algorithms_with_options() {
        let samples = sample_keys_all_allowed_algorithms();

        // any key is fine; pick one and we'll try variants of options
        let sample = &samples[0];

        for options in
            ["cert-authority", "cmd=\"bash\"", "foo,bar", "foo=1,bar=2"]
        {
            // We also have to append a comment; otherwise, the `ssh-key` parser
            // sees three fields and tries to parse alg/base64/comment instead
            // of options/alg/base64, which fails. With a fourth field, it
            // parses it correctly, and we reject it due to the presence of the
            // options.
            //
            // We may need to work around this if we want to allow options in
            // the future (either require a comment or use a smarter parser).
            let key = format!("{options} {sample} dummy-comment");
            let err =
                WicketSshAuthorizedKey::try_from(key.clone()).unwrap_err();
            assert!(
                err.contains("key contains options (none allowed)"),
                "unexpected error: {err:?}"
            );
        }
    }

    #[test]
    fn test_authorized_key_rejects_disallowed_algorithms() {
        let samples = sample_keys_disallowed_algorithms();

        for sample in &samples {
            let err = WicketSshAuthorizedKey::try_from(sample.to_string())
                .unwrap_err();
            assert!(
                err.contains("not supported: must be one of "),
                "unexpected error: {err:?}"
            );
        }
    }

    #[test]
    fn test_keys_create_enforces_limit() {
        let mut samples = sample_keys_all_allowed_algorithms();

        // extend samples by re-appending the first key with a different comment
        for i in 0..MAX_OPERATOR_KEYS {
            samples.push(format!("{} comment-{i}", samples[0]));
        }

        let samples = samples
            .into_iter()
            .map(|s| WicketSshKeyCreate {
                key: WicketSshAuthorizedKey::try_from(s).expect("valid key"),
                description: "test key".into(),
            })
            .collect::<Vec<_>>();

        for n in [0, 1, MAX_OPERATOR_KEYS] {
            let keys = WicketSshAuthKeysCreate::try_from(samples[..n].to_vec())
                .unwrap_or_else(|e| panic!("rejected {n} keys: {e}"));
            assert_eq!(keys.into_keys().count(), n);
        }

        let err = WicketSshAuthKeysCreate::try_from(
            samples[..MAX_OPERATOR_KEYS + 1].to_vec(),
        )
        .expect_err("too many keys should be rejected")
        .to_string();
        assert!(
            err.contains(&format!("limit is {MAX_OPERATOR_KEYS}")),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_keys_create_rejects_duplicates() {
        let mut samples = sample_keys_all_allowed_algorithms();

        // copy one of the keys again
        samples.push(samples[0].to_string());

        let samples = samples
            .into_iter()
            .map(|s| WicketSshKeyCreate {
                key: WicketSshAuthorizedKey::try_from(s).expect("valid key"),
                description: "test key".into(),
            })
            .collect::<Vec<_>>();

        let err = WicketSshAuthKeysCreate::try_from(samples)
            .expect_err("duplicate keys should be rejected")
            .to_string();
        assert!(err.contains("duplicate key"), "unexpected error: {err}");
    }

    // The schema's `maxItems` is necessarily a literal; confirm it matches the
    // constant we actually enforce.
    #[test]
    fn test_keys_create_schema_max_items_matches_constant() {
        let schema = schemars::schema_for!(WicketSshAuthKeysCreate);
        let max_items = schema
            .schema
            .array
            .expect("schema is an array")
            .max_items
            .expect("schema has maxItems");
        assert_eq!(usize::try_from(max_items).unwrap(), MAX_OPERATOR_KEYS);
    }

    // Confirm the list of supported algorithms in the doc comment on
    // `WicketSshAuthorizedKey` (which turns into the description in the OpenAPI
    // schema) matches the `ALLOWED_KEY_ALGS` constant.
    //
    // This test is inherently fragile in that it does a very simple parse of
    // the doc comment; if we reword/reformat that, we'll probably have to
    // update this test. That seems okay.
    #[test]
    fn test_key_algorithm_docs_match_constant() {
        let mut schema = schemars::schema_for!(WicketSshAuthorizedKey);
        let description = schema
            .schema
            .metadata()
            .description
            .as_ref()
            .expect("schema has description");
        println!("description = {description:?}");
        let needle = description
            .match_indices("Supported key algorithms are: ")
            .next()
            .expect("found needle in description");
        let mut remainder = &description[needle.0 + needle.1.len()..];

        let mut doc_algorithms = BTreeSet::new();
        while remainder.starts_with('`') {
            println!("parsing algorithm starting at {remainder:?}");

            // strip leading `
            remainder = &remainder[1..];

            // algorithm is content up to the next `
            let end = remainder
                .find('`')
                .expect("found closing delimiter for algorithm");
            doc_algorithms.insert(&remainder[..end]);

            remainder = &remainder[end + 1..];

            // we should either see a ", " to the next algorith, or a "." if
            // this is the end.
            if remainder.starts_with(", ") {
                remainder = &remainder[2..];
            } else if remainder.starts_with('.') {
                break;
            } else {
                panic!("unexpected trailing content: {remainder:?}");
            }
        }

        let expected_algorithms = WicketSshAuthorizedKey::ALLOWED_KEY_ALGS
            .iter()
            .map(|k| k.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(doc_algorithms, expected_algorithms);
    }
}
