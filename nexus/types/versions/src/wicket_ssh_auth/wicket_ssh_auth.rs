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
        //
        // The limit must be a literal here; a test confirms it matches
        // `MAX_OPERATOR_KEYS`, which validation enforces.
        #[schemars(length(max = 32))]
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
    /// This is a single line of an OpenSSH `authorized_keys` file. Options are
    /// not allowed. Supported key algorithms are: `ecdsa-sha2-nistp256`,
    /// `ecdsa-sha2-nistp384`, `ecdsa-sha2-nistp521`,
    /// `sk-ssh-ed25519@openssh.com`, `sk-ecdsa-sha2-nistp256@openssh.com`,
    /// `ssh-ed25519`, `ssh-rsa`.
    //
    // A test confirms this list matches `ALLOWED_KEY_ALGS`, which validation
    // enforces.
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
    pub kind: WicketSshAuthKind,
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
// `WicketSshAuthKind::PublicKeys::authorized_keys` (which is required to be a
// literal); a test confirms they match.
const MAX_OPERATOR_KEYS: usize = 32;

// A test ensures this list matches the doc comment on `WicketSshKey::key`. If
// you're updating this list in a new API version, update both places.
//
// This list matches the currently-supported algorithms listed by `sshd` at the
// time of writing (R24).
const ALLOWED_KEY_ALGS: &[ssh_key::Algorithm] = &[
    ssh_key::Algorithm::Ecdsa { curve: ssh_key::EcdsaCurve::NistP256 },
    ssh_key::Algorithm::Ecdsa { curve: ssh_key::EcdsaCurve::NistP384 },
    ssh_key::Algorithm::Ecdsa { curve: ssh_key::EcdsaCurve::NistP521 },
    ssh_key::Algorithm::Rsa { hash: None },
    ssh_key::Algorithm::SkEd25519,
    ssh_key::Algorithm::SkEcdsaSha2NistP256,
    ssh_key::Algorithm::Ed25519,
];

/// A `wicket` SSH auth setting that has passed validation, with each operator
/// key normalized to its OpenSSH public key encoding
///
/// The only way to build one from operator input is
/// `TryFrom<WicketSshAuthCreate>`, so code that requires this type (e.g., the
/// datastore insert) can't be handed unvalidated input.
#[derive(Clone, Debug)]
pub struct ValidatedWicketSshAuth(WicketSshAuthCreate);

impl ValidatedWicketSshAuth {
    /// An unauthenticated setting, which has nothing to validate.
    pub fn unauthenticated(description: impl Into<String>) -> Self {
        Self(WicketSshAuthCreate {
            description: description.into(),
            kind: WicketSshAuthKind::Unauthenticated,
        })
    }

    pub fn into_inner(self) -> WicketSshAuthCreate {
        self.0
    }
}

impl TryFrom<WicketSshAuthCreate> for ValidatedWicketSshAuth {
    type Error = Error;

    /// Checks the operator-supplied keys and normalizes each one to its
    /// OpenSSH public key encoding.
    ///
    /// Rejects more than `MAX_OPERATOR_KEYS` keys, duplicate keys (after
    /// normalization), and any key that is not a single `authorized_keys` line
    /// with no options and an allowed algorithm.
    fn try_from(params: WicketSshAuthCreate) -> Result<Self, Error> {
        const LABEL: &str = "authorized_keys";

        let WicketSshAuthCreate { description, kind } = params;

        let (authorized_keys, allow_support_keys) = match kind {
            WicketSshAuthKind::Unauthenticated => {
                return Ok(Self(WicketSshAuthCreate { description, kind }));
            }
            WicketSshAuthKind::PublicKeys {
                authorized_keys,
                allow_support_keys,
            } => (authorized_keys, allow_support_keys),
        };

        if authorized_keys.len() > MAX_OPERATOR_KEYS {
            return Err(Error::invalid_value(
                LABEL,
                format!(
                    "too many keys ({}); limit is {MAX_OPERATOR_KEYS}",
                    authorized_keys.len()
                ),
            ));
        }

        // Duplicate keys would cause primary key conflicts in the db.
        let mut seen = BTreeSet::new();
        let authorized_keys = authorized_keys
            .into_iter()
            .map(|WicketSshKey { key, description }| {
                let key = normalize_key(&key).map_err(|e| {
                    Error::invalid_value(LABEL, format!("{e:#}"))
                })?;
                if !seen.insert(key.clone()) {
                    return Err(Error::invalid_value(
                        LABEL,
                        format!("duplicate key: {key:?}"),
                    ));
                }
                Ok(WicketSshKey { key, description })
            })
            .collect::<Result<_, _>>()?;

        Ok(Self(WicketSshAuthCreate {
            description,
            kind: WicketSshAuthKind::PublicKeys {
                authorized_keys,
                allow_support_keys,
            },
        }))
    }
}

/// Parses `key` as a single `authorized_keys` line with no options and an
/// allowed algorithm, and returns it re-serialized in OpenSSH format.
fn normalize_key(key: &str) -> anyhow::Result<String> {
    let mut parsed_keys = AuthorizedKeys::new(key);
    let parsed_key = parsed_keys
        .next()
        .ok_or_else(|| anyhow!("SSH key cannot be empty"))?
        .with_context(|| format!("failed to parse key {key:?}"))?;

    if parsed_keys.next().is_some() {
        bail!("SSH key string contains multiple keys: {key:?}");
    }
    if !parsed_key.config_opts().is_empty() {
        bail!("SSH key contains options (none allowed): {key:?}");
    }
    let algorithm = parsed_key.public_key().algorithm();
    if !ALLOWED_KEY_ALGS.contains(&algorithm) {
        bail!(
            "SSH key algorithm `{algorithm}` not supported: must be one of {}",
            ALLOWED_KEY_ALGS
                .iter()
                .map(|k| k.as_str())
                .collect::<Vec<_>>()
                .join(",")
        );
    }

    // Re-serializing strips anything the parser discarded (e.g., leading `#`
    // comment lines).
    parsed_key.public_key().to_openssh().with_context(|| {
        format!("failed to serialize {key:?} in OpenSSH format")
    })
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
    use std::fs;
    use std::io;
    use std::io::BufRead;

    // The algorithm list in the doc comment on `WicketSshKey::key` ends up in
    // the schema's description for that field; confirm it matches
    // `ALLOWED_KEY_ALGS`.
    #[test]
    fn test_key_algorithm_docs_match_constant() {
        let mut schema = schemars::schema_for!(WicketSshKey);
        let description = schema
            .schema
            .object()
            .properties
            .remove("key")
            .expect("schema has a `key` property")
            .into_object()
            .metadata
            .and_then(|m| m.description)
            .expect("`key` has a description");

        // The list is a comma-separated run of backticked names ending the
        // description, so the names are the odd-numbered pieces between
        // backticks.
        let (_, list) = description
            .split_once("Supported key algorithms are: ")
            .expect("description has an algorithm list");
        assert!(list.starts_with('`'), "unexpected list contents: {list:?}");
        assert!(list.ends_with("`."), "unexpected list contents: {list:?}");
        let doc_algorithms =
            list.split('`').skip(1).step_by(2).collect::<BTreeSet<_>>();

        let expected_algorithms = ALLOWED_KEY_ALGS
            .iter()
            .map(|k| k.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(doc_algorithms, expected_algorithms);
    }

    // The schema's `maxItems` is necessarily a literal; confirm it matches the
    // constant we actually enforce.
    #[test]
    fn test_schema_max_items_matches_constant() {
        let schema = schemars::schema_for!(WicketSshAuthKind);
        let max_items = schema
            .schema
            .subschemas
            .expect("schema has subschemas")
            .one_of
            .expect("schema has variants")
            .into_iter()
            .find_map(|schema| {
                schema
                    .into_object()
                    .object
                    .expect("schema has object")
                    .properties
                    .remove("authorized_keys")
            })
            .expect("found authorized_keys property")
            .into_object()
            .array
            .expect("authorized_keys describes an array")
            .max_items
            .expect("authorized_keys has max_items");
        assert_eq!(usize::try_from(max_items).unwrap(), MAX_OPERATOR_KEYS);
    }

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

    fn create_keys<S: Into<String>>(
        keys: impl IntoIterator<Item = S>,
    ) -> WicketSshAuthCreate {
        WicketSshAuthCreate {
            description: "test setting".into(),
            kind: WicketSshAuthKind::PublicKeys {
                authorized_keys: keys
                    .into_iter()
                    .map(|key| WicketSshKey {
                        key: key.into(),
                        description: "test key".into(),
                    })
                    .collect(),
                allow_support_keys: false,
            },
        }
    }

    fn validated_keys(params: WicketSshAuthCreate) -> Vec<String> {
        let validated =
            ValidatedWicketSshAuth::try_from(params).expect("valid request");
        match validated.into_inner().kind {
            WicketSshAuthKind::PublicKeys { authorized_keys, .. } => {
                authorized_keys.into_iter().map(|k| k.key).collect()
            }
            WicketSshAuthKind::Unauthenticated => {
                panic!("unexpected kind")
            }
        }
    }

    fn validate_err(params: WicketSshAuthCreate) -> String {
        ValidatedWicketSshAuth::try_from(params)
            .expect_err("request should be rejected")
            .to_string()
    }

    #[test]
    fn test_validate_unauthenticated() {
        let params = WicketSshAuthCreate {
            description: "test setting".into(),
            kind: WicketSshAuthKind::Unauthenticated,
        };
        assert_eq!(
            ValidatedWicketSshAuth::try_from(params.clone())
                .unwrap()
                .into_inner(),
            params
        );
    }

    #[test]
    fn test_validate_accepts_all_allowed_algorithms() {
        let samples = sample_keys_all_allowed_algorithms();

        // Keys that are already normalized are returned as-is.
        assert_eq!(validated_keys(create_keys(samples.clone())), samples);

        // If this fails, `ALLOWED_KEY_ALGS` gained an algorithm with no
        // sample key in this test.
        let seen = samples
            .iter()
            .map(|s| s.split_once(' ').unwrap().0)
            .collect::<BTreeSet<_>>();
        let expected = ALLOWED_KEY_ALGS
            .iter()
            .map(|k| k.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(seen, expected);
    }

    #[test]
    fn test_validate_normalizes_keys() {
        let sample = sample_keys_all_allowed_algorithms().pop().unwrap();
        let messy = format!("# a comment\n{sample}\n");
        assert_eq!(validated_keys(create_keys([messy])), [sample]);
    }

    #[test]
    fn test_validate_rejects_invalid_keys() {
        let samples = sample_keys_all_allowed_algorithms();
        let sample0 = &samples[0];
        let sample1 = &samples[1];
        for (key, expected_err) in [
            ("", "SSH key cannot be empty"),
            ("not a key", "failed to parse key"),
            (&format!("{sample0}\n{sample1}"), "contains multiple keys"),
        ] {
            let err = validate_err(create_keys([key]));
            assert!(err.contains(expected_err), "unexpected error: {err:?}");
        }
    }

    #[test]
    fn test_validate_rejects_allowed_algorithms_with_options() {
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
            let err = validate_err(create_keys([key]));
            assert!(
                err.contains("key contains options (none allowed)"),
                "unexpected error: {err:?}"
            );
        }
    }

    #[test]
    fn test_validate_rejects_disallowed_algorithms() {
        for sample in sample_keys_disallowed_algorithms() {
            let err = validate_err(create_keys([sample]));
            assert!(
                err.contains("not supported: must be one of "),
                "unexpected error: {err:?}"
            );
        }
    }

    #[test]
    fn test_validate_enforces_limit() {
        let mut samples = sample_keys_all_allowed_algorithms();

        // extend samples by re-appending the first key with a different comment
        for i in 0..MAX_OPERATOR_KEYS {
            samples.push(format!("{} comment-{i}", samples[0]));
        }

        for n in [0, 1, MAX_OPERATOR_KEYS] {
            assert_eq!(validated_keys(create_keys(&samples[..n])).len(), n);
        }

        let err = validate_err(create_keys(&samples[..MAX_OPERATOR_KEYS + 1]));
        assert!(
            err.contains(&format!("limit is {MAX_OPERATOR_KEYS}")),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_validate_rejects_duplicates() {
        let samples = sample_keys_all_allowed_algorithms();
        let sample = &samples[0];

        // An exact copy is a duplicate, and so is a key that matches after
        // normalization.
        for dup in [sample.clone(), format!("# a comment\n{sample}")] {
            let mut keys = samples.clone();
            keys.push(dup);
            let err = validate_err(create_keys(keys));
            assert!(err.contains("duplicate key"), "unexpected error: {err}");
        }
    }
}
