// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Validation of operator-supplied `wicket` SSH authentication settings.

use crate::external_api::wicket_ssh_auth::WicketSshAuthCreate;
use crate::external_api::wicket_ssh_auth::WicketSshAuthKind;
use crate::external_api::wicket_ssh_auth::WicketSshKey;
use anyhow::Context;
use anyhow::anyhow;
use anyhow::bail;
use omicron_common::api::external::Error;
use ssh_key::AuthorizedKeys;
use ssh_key::public::KeyData;
use std::collections::BTreeSet;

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

// Minimum RSA key size.
//
// This is consistent with NIST SP 800-78-5 ("Cryptographic Algorithms and Key
// Sizes for Personal Identity Verification"), which recommends an RSA minimum
// size of 2048 through the year 2030.
const MIN_RSA_KEY_SIZE_BITS: u32 = 2048;

// A test ensures this list matches the doc comment on
// `WicketSshKey::public_key`. If you're updating this list in a new API
// version, update both places.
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
    /// Requirements:
    ///
    /// * At most `MAX_OPERATOR_KEYS`
    /// * No duplicate keys (after normalization)
    /// * Each key is a single `authorized_keys` line
    /// * No `authorized_keys` options
    /// * Only allowed algorithms (`ALLOWED_KEY_ALGS`)
    /// * RSA keys are sufficiently large (`MIN_RSA_KEY_SIZE_BITS`)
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
            .map(|WicketSshKey { public_key, description }| {
                let public_key = normalize_key(&public_key).map_err(|e| {
                    Error::invalid_value(LABEL, format!("{e:#}"))
                })?;
                if !seen.insert(public_key.clone()) {
                    return Err(Error::invalid_value(
                        LABEL,
                        format!("duplicate key: {public_key:?}"),
                    ));
                }
                Ok(WicketSshKey { public_key, description })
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

/// Parses `key` as a single `authorized_keys` line returns it re-serialized in
/// OpenSSH format, performing additional validation along the way:
///
/// * only allowed algorithms
/// * if RSA, key size is not too small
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

    // If this is an RSA key, enforce the minimum key size to avoid accepting
    // keys that sshd itself won't allow.
    if let KeyData::Rsa(rsa) = parsed_key.public_key().key_data() {
        if rsa.key_size() < MIN_RSA_KEY_SIZE_BITS {
            bail!(
                "RSA key is only {} bits \
                 (must be at least {MIN_RSA_KEY_SIZE_BITS}): {key:?}",
                rsa.key_size(),
            );
        }
    }

    // Re-serializing strips anything the parser discarded (e.g., leading `#`
    // comment lines).
    parsed_key.public_key().to_openssh().with_context(|| {
        format!("failed to serialize {key:?} in OpenSSH format")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io;
    use std::io::BufRead;

    // The algorithm list in the doc comment on `WicketSshKey::public_key` ends
    // up in the schema's description for that field; confirm it matches
    // `ALLOWED_KEY_ALGS`.
    #[test]
    fn test_key_algorithm_docs_match_constant() {
        let mut schema = schemars::schema_for!(WicketSshKey);
        let description = schema
            .schema
            .object()
            .properties
            .remove("public_key")
            .expect("schema has a `public_key` property")
            .into_object()
            .metadata
            .and_then(|m| m.description)
            .expect("`public_key` has a description");

        // The list is a comma-separated run of backticked names contained in a
        // sentence of the docs; find that sentence and extract the list. The
        // names we want will be the odd-numbered items after splitting the list
        // on backticks.
        let (_, rest) = description
            .split_once("Supported key algorithms are: ")
            .expect("description has an algorithm list");
        let (list, _) = rest
            .split_once("`.")
            .expect("algorithm list sentence ends with '`.'");
        assert!(list.starts_with('`'), "unexpected list contents: {list:?}");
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
                        public_key: key.into(),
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
                authorized_keys.into_iter().map(|k| k.public_key).collect()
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

    #[test]
    fn test_validate_rejects_small_rsa_keys() {
        // manually generated throwaway 512-bit RSA key, via
        // `openssl genrsa -out tmp_rsa_512 512` and then munging into
        // authorized_keys format.
        let rsa_512 = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAAAQQD0u3eVktLZFCXQsPXvtJBhym6BZ/DZNI3bvlbV4zyXTzEgC8AP+2H3qh7CLQyIsDWAvSEstfnpt3fnYkI91LG3";
        let err = validate_err(create_keys([rsa_512]));
        assert!(
            err.contains(&format!(
                "RSA key is only 512 bits \
                 (must be at least {MIN_RSA_KEY_SIZE_BITS})"
            )),
            "unexpected error: {err}"
        );

        // manually generated throwaway 1024-bit RSA key, via
        // `ssh-keygen -f testkey -t rsa -b 1024`
        let rsa_1024 = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAAAgQDoba2sxAp5rnrjwikHVMo0lVivSndWmDcqKDxsAOIt9Y9kxAXDslkp7bD+I7jCX9TdnllICkloAeD2ufnih1cKwKStnLmxJbHP8ZtiQW90JWrrTuTJIONVZm3H6+wyv0zFSRFuNAa1bVr+MPVZtJRxxoHsl+iLDbpHrCpt5UViRw==";
        let err = validate_err(create_keys([rsa_1024]));
        assert!(
            err.contains(&format!(
                "RSA key is only 1024 bits \
                 (must be at least {MIN_RSA_KEY_SIZE_BITS})"
            )),
            "unexpected error: {err}"
        );
    }
}
