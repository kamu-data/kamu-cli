// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crypto_utils::{SecretCryptor, jwe};
use internal_error::{ErrorIntoInternal, InternalError};
use kamu_resources::{ResourceLinterSpec, ResourceValidateSpec, ResourceWarning};

use crate::resources::spec_lints;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// RFC-18-shaped secret: either a bare string (plaintext shorthand, accepted
/// on input via ODF's `StructOrString`) or an object `{ value,
/// contentEncoding? }`. `contentEncoding` labels how `value` is encoded:
/// absent means plaintext; `"jwe"` is the encrypted form the node produces on
/// apply (an RFC-7516 compact JWE token); `"aes256gcm"` is a legacy read-only
/// form (`hex(nonce ‖ ciphertext)`) emitted only by the env-var backfill
/// migrations. Once parsed, a secret always round-trips as the structured
/// form — there is no retained flag for "was this written as shorthand."
pub type Secret = odf::metadata::config::Secret;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_resources::declare_rfc_spec_newtype!(
    SecretSetSpec,
    dto = odf::metadata::config::SecretSetSpec,
    proxy = odf::metadata::serde::yaml::config::SecretSetSpec,
    proxy_path = "odf::metadata::serde::yaml::config::SecretSetSpec"
);

// Field-identical to `SecretSetSpec`, but kept as its own type (not a `type`
// alias) so validation/linting attach to the write-path type the framework
// actually asks for — see `ResourceSpecFromInput`.
kamu_resources::declare_rfc_spec_newtype!(
    SecretSetSpecInput,
    dto = odf::metadata::config::SecretSetSpecInput,
    proxy = odf::metadata::serde::yaml::config::SecretSetSpecInput,
    proxy_path = "odf::metadata::serde::yaml::config::SecretSetSpecInput"
);

impl kamu_resources::ResourceSpecFromInput<SecretSetSpecInput> for SecretSetSpec {
    fn try_from_input(input: SecretSetSpecInput) -> Result<Self, InternalError> {
        Ok(Self(odf::metadata::config::SecretSetSpec {
            secrets: input.0.secrets,
        }))
    }

    fn into_input(self) -> SecretSetSpecInput {
        SecretSetSpecInput(odf::metadata::config::SecretSetSpecInput {
            secrets: self.0.secrets,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `contentEncoding` for a compact JWE token — the form written on apply.
pub const CONTENT_ENCODING_JWE: &str = "jwe";

/// `contentEncoding` for the legacy `hex(nonce ‖ ciphertext)` AES-GCM form,
/// produced only by the env-var backfill migrations and read (never written)
/// by the node.
pub const CONTENT_ENCODING_AES256GCM: &str = "aes256gcm";

/// The parsed form of `Secret::content_encoding`. Every site that needs to
/// tell encodings apart matches on this instead of comparing raw strings, so
/// the compiler forces every such site to be revisited when a new encoding is
/// added.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentEncoding {
    /// Compact JWE token — the form the node writes on apply.
    Jwe,
    /// Legacy `hex(nonce ‖ ciphertext)` AES-GCM form, read-only, produced only
    /// by the env-var backfill migrations.
    Aes256Gcm,
}

impl ContentEncoding {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Jwe => CONTENT_ENCODING_JWE,
            Self::Aes256Gcm => CONTENT_ENCODING_AES256GCM,
        }
    }

    /// Parses a `contentEncoding` string, returning `None` for anything not
    /// recognized (callers decide how to report an unknown encoding).
    pub fn parse(content_encoding: &str) -> Option<Self> {
        match content_encoding {
            CONTENT_ENCODING_JWE => Some(Self::Jwe),
            CONTENT_ENCODING_AES256GCM => Some(Self::Aes256Gcm),
            _ => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Methods on the RFC-generated [`Secret`] DTO. A bare `type` alias can't
/// carry inherent impls, so these attach via an extension trait — see
/// [`Variable`](crate::Variable)'s alias for the leaf type that needed none.
pub trait SecretExt {
    /// The plaintext string for a non-encrypted secret.
    ///
    /// Panics on an encrypted secret — callers must gate on
    /// [`Self::is_encrypted`] first.
    fn literal_value(&self) -> &str;

    fn is_encrypted(&self) -> bool;

    /// The parsed `contentEncoding`. `None` both for a plaintext secret and
    /// for an unrecognized encoding string — validation
    /// (`validate_encrypted_secret`) is what rejects the latter.
    fn content_encoding(&self) -> Option<ContentEncoding>;

    /// The encrypted token, if this is an encrypted secret — used by the
    /// pre-apply idempotency check to compare/reuse an existing ciphertext.
    fn as_encrypted(&self) -> Option<&str>;

    /// Decrypt to plaintext bytes, dispatching on `contentEncoding`:
    /// `jwe` → JWE-decrypt; `aes256gcm` → legacy hex form; absent → the value
    /// is already plaintext.
    fn decrypt_plaintext_bytes(&self, cryptor: &SecretCryptor) -> Result<Vec<u8>, InternalError>;

    /// Decrypt to a plaintext string, as [`Self::decrypt_plaintext_bytes`].
    /// A value that is not UTF-8 fails with an error that never holds the
    /// value.
    fn decrypt_plaintext(&self, cryptor: &SecretCryptor) -> Result<String, InternalError>;
}

impl SecretExt for Secret {
    fn literal_value(&self) -> &str {
        assert!(
            self.content_encoding.is_none(),
            "literal_value() called on encrypted secret"
        );
        &self.value
    }

    fn is_encrypted(&self) -> bool {
        self.content_encoding.is_some()
    }

    fn content_encoding(&self) -> Option<ContentEncoding> {
        self.content_encoding
            .as_deref()
            .and_then(ContentEncoding::parse)
    }

    fn as_encrypted(&self) -> Option<&str> {
        self.content_encoding
            .is_some()
            .then_some(self.value.as_str())
    }

    fn decrypt_plaintext_bytes(&self, cryptor: &SecretCryptor) -> Result<Vec<u8>, InternalError> {
        match self.content_encoding.as_deref() {
            None => Ok(self.value.as_bytes().to_vec()),
            Some(other) => match ContentEncoding::parse(other) {
                Some(ContentEncoding::Jwe) => cryptor.decrypt_jwe(&self.value),
                Some(ContentEncoding::Aes256Gcm) => {
                    cryptor.decrypt_legacy_aes256gcm_hex(&self.value)
                }
                None => InternalError::bail(format!("unknown secret contentEncoding '{other}'")),
            },
        }
    }

    fn decrypt_plaintext(&self, cryptor: &SecretCryptor) -> Result<String, InternalError> {
        String::from_utf8(self.decrypt_plaintext_bytes(cryptor)?)
            .map_err(|e| e.utf8_error().int_err())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl SecretSetSpecInput {
    pub const MAX_SECRETS: usize = 256;
    pub const MAX_SECRET_VALUE_LEN: usize = 16 * 1024;
    pub const WARNING_SECRET_VALUE_LEN: usize = 1024;
    pub const RESERVED_SECRET_PREFIX: &str = "KAMU_";

    pub const WARNING_CODE_RESERVED_SECRET_PREFIX: &str = "reserved_secret_prefix";
    pub const WARNING_CODE_LONG_SECRET_VALUE: &str = "long_secret_value";
    pub const WARNING_CODE_CASE_COLLIDING_NAMES: &str = "case_colliding_names";
    pub const WARNING_CODE_SUSPICIOUS_VALUE_WHITESPACE: &str = "suspicious_value_whitespace";
    pub const WARNING_CODE_UNEXPANDED_INTERPOLATION: &str = "unexpanded_interpolation";

    pub fn is_valid_secret_name(name: &str) -> bool {
        let mut chars = name.chars();

        match chars.next() {
            Some(c) if c == '_' || c.is_ascii_alphabetic() => {}
            _ => return false,
        }

        chars.all(|c| c == '_' || c.is_ascii_alphabetic() || c.is_ascii_digit())
    }

    /// Validate an encrypted secret (`content_encoding` is `Some`). Checks the
    /// encoding is one we recognize and that `value` is structurally plausible
    /// for it, without needing the encryption key.
    fn validate_encrypted_secret(
        name: &str,
        value: &str,
        content_encoding: &str,
    ) -> Result<(), SecretSetSpecValidationError> {
        let invalid = |reason: &str| SecretSetSpecValidationError::InvalidEncryptedSecret {
            name: name.to_string(),
            reason: reason.to_string(),
        };

        if value.is_empty() {
            return Err(invalid("encrypted value is empty"));
        }

        match ContentEncoding::parse(content_encoding) {
            Some(ContentEncoding::Jwe) => {
                if !jwe::looks_like_compact(value) {
                    return Err(invalid("value is not a compact JWE token"));
                }
            }
            Some(ContentEncoding::Aes256Gcm) => {
                let bytes =
                    hex::decode(value).map_err(|_| invalid("aes256gcm value is not valid hex"))?;
                if bytes.len() <= SecretCryptor::AES_NONCE_LEN {
                    return Err(invalid(
                        "aes256gcm value is too short to contain a nonce and ciphertext",
                    ));
                }
            }
            None => {
                return Err(SecretSetSpecValidationError::UnknownContentEncoding {
                    name: name.to_string(),
                    content_encoding: content_encoding.to_string(),
                });
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceValidateSpec for SecretSetSpecInput {
    type ValidationError = SecretSetSpecValidationError;

    fn validate(&self) -> Result<(), Self::ValidationError> {
        self.validate_against(None)
    }

    fn validate_update(&self, current: &Self) -> Result<(), Self::ValidationError> {
        self.validate_against(Some(&current.secrets))
    }
}

impl SecretSetSpecInput {
    /// Entries of `current` written before a rule existed stay valid: a kept
    /// name skips the name rule, an unchanged entry skips the value rules, and
    /// a set already over the limit may shrink but not grow. The pre-apply hook
    /// reuses the stored ciphertext of a secret whose plaintext is unchanged,
    /// so such a secret compares equal here.
    fn validate_against(
        &self,
        current: Option<&odf::metadata::config::Secrets>,
    ) -> Result<(), SecretSetSpecValidationError> {
        let entries = &self.secrets.entries;

        if entries.is_empty() {
            return Err(SecretSetSpecValidationError::EmptySecrets);
        }

        let max_entries = current.map_or(Self::MAX_SECRETS, |current| {
            current.entries.len().max(Self::MAX_SECRETS)
        });
        if entries.len() > max_entries {
            return Err(SecretSetSpecValidationError::TooManySecrets {
                actual: entries.len(),
                max: Self::MAX_SECRETS,
            });
        }

        for (name, secret) in entries {
            let current_secret = current.and_then(|current| current.entries.get(name));

            if current_secret.is_none() && !Self::is_valid_secret_name(name) {
                return Err(SecretSetSpecValidationError::InvalidSecretName { name: name.clone() });
            }

            if current_secret == Some(secret) {
                continue;
            }

            if let Some(content_encoding) = &secret.content_encoding {
                Self::validate_encrypted_secret(name, &secret.value, content_encoding)?;
                continue;
            }

            let value = secret.literal_value();

            if value.is_empty() {
                return Err(SecretSetSpecValidationError::EmptySecretValue { name: name.clone() });
            }

            if value.len() > Self::MAX_SECRET_VALUE_LEN {
                return Err(SecretSetSpecValidationError::SecretValueTooLong {
                    name: name.clone(),
                    actual: value.len(),
                    max: Self::MAX_SECRET_VALUE_LEN,
                });
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceLinterSpec for SecretSetSpecInput {
    fn lint_warnings(&self) -> Vec<ResourceWarning> {
        let mut warnings = Vec::new();

        // A collision spans two entries, so it is resolved once up front
        // rather than per entry.
        let collisions = spec_lints::CaseCollisions::scan(&self.secrets.entries);

        for (name, secret) in &self.secrets.entries {
            if name.starts_with(Self::RESERVED_SECRET_PREFIX) {
                warnings.push(ResourceWarning {
                    code: Self::WARNING_CODE_RESERVED_SECRET_PREFIX.to_string(),
                    path: Some(format!("spec.secrets.{name}")),
                    message: format!(
                        "Secret '{name}' uses reserved '{prefix}' prefix",
                        prefix = Self::RESERVED_SECRET_PREFIX
                    ),
                });
            }

            // No credential-material lint here: a secret named `API_TOKEN`
            // holding a token is correct, not suspicious.

            if let Some(other) = collisions.other(name) {
                warnings.push(ResourceWarning {
                    code: Self::WARNING_CODE_CASE_COLLIDING_NAMES.to_string(),
                    path: Some(format!("spec.secrets.{name}")),
                    message: format!(
                        "Secret '{name}' differs only by case from '{other}'; they are stored as \
                         distinct secrets and may collide wherever names are compared \
                         case-insensitively"
                    ),
                });
            }

            // Skipped for an encrypted secret: its bytes are ciphertext, not
            // author-written text.
            if !secret.is_encrypted() {
                let value = secret.literal_value();
                let value_shape = spec_lints::ValueShape::new(value);

                if value_shape.has_suspicious_whitespace() {
                    warnings.push(ResourceWarning {
                        code: Self::WARNING_CODE_SUSPICIOUS_VALUE_WHITESPACE.to_string(),
                        path: Some(format!("spec.secrets.{name}.value")),
                        message: format!(
                            "Secret '{name}' value has leading, trailing, or embedded whitespace; \
                             it is stored verbatim"
                        ),
                    });
                }

                if value_shape.has_unexpanded_interpolation() {
                    warnings.push(ResourceWarning {
                        code: Self::WARNING_CODE_UNEXPANDED_INTERPOLATION.to_string(),
                        path: Some(format!("spec.secrets.{name}.value")),
                        message: format!(
                            "Secret '{name}' value contains interpolation syntax; specs are not \
                             templated and the value is stored literally"
                        ),
                    });
                }

                if value.len() > Self::WARNING_SECRET_VALUE_LEN {
                    warnings.push(ResourceWarning {
                        code: Self::WARNING_CODE_LONG_SECRET_VALUE.to_string(),
                        path: Some(format!("spec.secrets.{name}.value")),
                        message: format!(
                            "Secret '{name}' value is unusually long: got {actual}, warning \
                             threshold is {threshold}",
                            actual = value.len(),
                            threshold = Self::WARNING_SECRET_VALUE_LEN
                        ),
                    });
                }
            }
        }

        warnings
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum SecretSetSpecValidationError {
    #[error("secret set must contain at least one secret")]
    EmptySecrets,

    #[error("too many secrets: got {actual}, max is {max}")]
    TooManySecrets { actual: usize, max: usize },

    #[error("invalid secret name '{name}': expected regex ^[A-Za-z_][A-Za-z0-9_]*$")]
    InvalidSecretName { name: String },

    #[error("secret '{name}' has empty value")]
    EmptySecretValue { name: String },

    #[error("secret '{name}' value is too long: got {actual}, max is {max}")]
    SecretValueTooLong {
        name: String,
        actual: usize,
        max: usize,
    },

    #[error("secret '{name}' has invalid encrypted value: {reason}")]
    InvalidEncryptedSecret { name: String, reason: String },

    #[error("secret '{name}' has unknown contentEncoding '{content_encoding}'")]
    UnknownContentEncoding {
        name: String,
        content_encoding: String,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use crypto_utils::SecretCryptor;

    use super::{
        CONTENT_ENCODING_AES256GCM,
        CONTENT_ENCODING_JWE,
        Secret,
        SecretExt,
        SecretSetSpec,
        SecretSetSpecInput,
        SecretSetSpecValidationError,
    };

    // A 32-byte key for building real JWE / aes256gcm test values.
    const TEST_KEY: &str = "0123456789abcdef0123456789abcdef";

    fn make_spec(entries: impl IntoIterator<Item = (impl Into<String>, Secret)>) -> SecretSetSpec {
        SecretSetSpec(odf::metadata::config::SecretSetSpec {
            secrets: make_secrets(entries),
        })
    }

    fn make_spec_input(
        entries: impl IntoIterator<Item = (impl Into<String>, Secret)>,
    ) -> SecretSetSpecInput {
        SecretSetSpecInput(odf::metadata::config::SecretSetSpecInput {
            secrets: make_secrets(entries),
        })
    }

    fn make_secrets(
        entries: impl IntoIterator<Item = (impl Into<String>, Secret)>,
    ) -> odf::metadata::config::Secrets {
        odf::metadata::config::Secrets {
            entries: entries
                .into_iter()
                .map(|(name, secret)| (name.into(), secret))
                .collect(),
        }
    }

    /// A plaintext structured secret (`{ value }`, no encoding).
    fn plaintext_value(value: &str) -> Secret {
        Secret {
            value: value.to_string(),
            content_encoding: None,
        }
    }

    /// A real encrypted JWE secret for `plaintext`.
    fn jwe_secret(plaintext: &str) -> Secret {
        let cryptor = SecretCryptor::try_new(TEST_KEY).unwrap();
        Secret {
            value: cryptor.encrypt_to_jwe(plaintext.as_bytes()).unwrap(),
            content_encoding: Some(CONTENT_ENCODING_JWE.to_string()),
        }
    }

    #[test]
    fn deserializes_scalar_secret_syntax() {
        let spec: SecretSetSpec = serde_json::from_value(serde_json::json!({
            "secrets": {
                "API_TOKEN": "secret-value",
            }
        }))
        .unwrap();

        assert_eq!(
            spec,
            make_spec([("API_TOKEN", plaintext_value("secret-value"))])
        );
    }

    #[test]
    fn deserializes_structured_secret_syntax() {
        let spec: SecretSetSpec = serde_json::from_value(serde_json::json!({
            "secrets": {
                "API_TOKEN": {
                    "value": "secret-value",
                },
            }
        }))
        .unwrap();

        assert_eq!(
            spec,
            make_spec([("API_TOKEN", plaintext_value("secret-value"))])
        );
    }

    #[test]
    fn serializes_secret_as_structured_syntax() {
        // Scalar shorthand is accepted on input but always round-trips as the
        // structured form once parsed — there is no retained "was shorthand" flag.
        let value =
            serde_json::to_value(make_spec([("API_TOKEN", plaintext_value("secret-value"))]))
                .unwrap();

        assert_eq!(
            value,
            serde_json::json!({
                "secrets": {
                    "API_TOKEN": {
                        "value": "secret-value",
                    },
                }
            })
        );
    }

    #[test]
    fn lints_reserved_prefix_warning() {
        use kamu_resources::ResourceLinterSpec;

        let spec = make_spec_input([("KAMU_INTERNAL", plaintext_value("value"))]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            warnings[0].code,
            SecretSetSpecInput::WARNING_CODE_RESERVED_SECRET_PREFIX
        );
        assert_eq!(
            warnings[0].path,
            Some("spec.secrets.KAMU_INTERNAL".to_string())
        );
    }

    #[test]
    fn lints_case_colliding_names() {
        use kamu_resources::ResourceLinterSpec;

        let spec = make_spec_input([
            ("DB_HOST", plaintext_value("a")),
            ("db_host", plaintext_value("b")),
        ]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            warnings[0].code,
            SecretSetSpecInput::WARNING_CODE_CASE_COLLIDING_NAMES
        );
        assert_eq!(warnings[0].path, Some("spec.secrets.db_host".to_string()));
        assert!(warnings[0].message.contains("DB_HOST"));
    }

    #[test]
    fn lints_suspicious_value_whitespace() {
        use kamu_resources::ResourceLinterSpec;

        let spec = make_spec_input([("API_TOKEN", plaintext_value("token-value\n"))]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            warnings[0].code,
            SecretSetSpecInput::WARNING_CODE_SUSPICIOUS_VALUE_WHITESPACE
        );
        assert_eq!(
            warnings[0].path,
            Some("spec.secrets.API_TOKEN.value".to_string())
        );
    }

    #[test]
    fn lints_no_whitespace_warning_for_a_plaintext_pem_key() {
        use kamu_resources::ResourceLinterSpec;

        // A PEM-armored key is legitimately multiline plaintext secret
        // material — it must not trip `suspicious_value_whitespace` on every
        // apply.
        let pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKC\n-----END RSA PRIVATE KEY-----";
        let spec = make_spec_input([("TLS_PRIVATE_KEY", plaintext_value(pem))]);

        let warnings = spec.lint_warnings();
        assert!(
            warnings
                .iter()
                .all(|w| w.code != SecretSetSpecInput::WARNING_CODE_SUSPICIOUS_VALUE_WHITESPACE),
            "unexpected suspicious_value_whitespace warning: {warnings:?}"
        );
    }

    #[test]
    fn lints_unexpanded_interpolation() {
        use kamu_resources::ResourceLinterSpec;

        let spec = make_spec_input([("API_TOKEN", plaintext_value("${VAULT_TOKEN}"))]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            warnings[0].code,
            SecretSetSpecInput::WARNING_CODE_UNEXPANDED_INTERPOLATION
        );
        assert_eq!(
            warnings[0].path,
            Some("spec.secrets.API_TOKEN.value".to_string())
        );
    }

    #[test]
    fn lints_no_value_shape_warnings_for_encrypted_secret() {
        use kamu_resources::ResourceLinterSpec;

        // A JWE token is ciphertext: its bytes say nothing about what the
        // author wrote, so the value-shape lints must skip it.
        let spec = make_spec_input([("API_TOKEN", jwe_secret("token-value\n"))]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 0);
    }

    #[test]
    fn lints_long_value_warning() {
        use kamu_resources::ResourceLinterSpec;

        let long_value = "x".repeat(SecretSetSpecInput::WARNING_SECRET_VALUE_LEN + 1);
        let spec = make_spec_input([("SECRET_KEY", plaintext_value(&long_value))]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            warnings[0].code,
            SecretSetSpecInput::WARNING_CODE_LONG_SECRET_VALUE
        );
        assert_eq!(
            warnings[0].path,
            Some("spec.secrets.SECRET_KEY.value".to_string())
        );
    }

    #[test]
    fn lints_multiple_warnings() {
        use kamu_resources::ResourceLinterSpec;

        let long_value = "x".repeat(SecretSetSpecInput::WARNING_SECRET_VALUE_LEN + 1);
        let spec = make_spec_input([
            ("KAMU_TOKEN", plaintext_value("short")),
            ("my_key", plaintext_value(&long_value)),
        ]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 2);
        assert_eq!(
            warnings
                .iter()
                .filter(|w| w.code == SecretSetSpecInput::WARNING_CODE_RESERVED_SECRET_PREFIX)
                .count(),
            1
        );
        assert_eq!(
            warnings
                .iter()
                .filter(|w| w.code == SecretSetSpecInput::WARNING_CODE_LONG_SECRET_VALUE)
                .count(),
            1
        );
    }

    #[test]
    fn lints_no_warnings_for_valid_secret() {
        use kamu_resources::ResourceLinterSpec;

        // `API_TOKEN` is a credential-shaped name, but a credential in a
        // `SecretSet` is exactly right — the `secret_material_in_variable`
        // lint is deliberately not mirrored here.
        let spec = make_spec_input([("API_TOKEN", plaintext_value("secret-value"))]);

        let warnings = spec.lint_warnings();
        assert_eq!(warnings.len(), 0);
    }

    #[test]
    fn deserializes_encrypted_jwe_secret_syntax() {
        let cryptor = SecretCryptor::try_new(TEST_KEY).unwrap();
        let token = cryptor.encrypt_to_jwe(b"secret-value").unwrap();

        let spec: SecretSetSpec = serde_json::from_value(serde_json::json!({
            "secrets": {
                "API_TOKEN": {
                    "value": token,
                    "contentEncoding": CONTENT_ENCODING_JWE,
                },
            }
        }))
        .unwrap();

        assert_eq!(
            spec,
            make_spec([(
                "API_TOKEN",
                Secret {
                    value: token,
                    content_encoding: Some(CONTENT_ENCODING_JWE.to_string()),
                },
            )])
        );
    }

    #[test]
    fn serializes_encrypted_jwe_secret_syntax() {
        let cryptor = SecretCryptor::try_new(TEST_KEY).unwrap();
        let token = cryptor.encrypt_to_jwe(b"secret-value").unwrap();

        let value = serde_json::to_value(make_spec([(
            "API_TOKEN",
            Secret {
                value: token.clone(),
                content_encoding: Some(CONTENT_ENCODING_JWE.to_string()),
            },
        )]))
        .unwrap();

        assert_eq!(
            value,
            serde_json::json!({
                "secrets": {
                    "API_TOKEN": {
                        "value": token,
                        "contentEncoding": CONTENT_ENCODING_JWE,
                    },
                }
            })
        );
    }

    #[test]
    fn validate_accepts_encrypted_jwe_variant() {
        use kamu_resources::ResourceValidateSpec;

        let spec = make_spec_input([("API_TOKEN", jwe_secret("secret-value"))]);

        assert!(spec.validate().is_ok());
    }

    #[test]
    fn validate_rejects_malformed_jwe_token() {
        use kamu_resources::ResourceValidateSpec;

        let spec = make_spec_input([(
            "API_TOKEN",
            Secret {
                value: "not-a-jwe-token".to_string(),
                content_encoding: Some(CONTENT_ENCODING_JWE.to_string()),
            },
        )]);

        assert_matches!(
            spec.validate(),
            Err(SecretSetSpecValidationError::InvalidEncryptedSecret { .. })
        );
    }

    #[test]
    fn validate_rejects_unknown_content_encoding() {
        use kamu_resources::ResourceValidateSpec;

        let spec = make_spec_input([(
            "API_TOKEN",
            Secret {
                value: "whatever".to_string(),
                content_encoding: Some("rot13".to_string()),
            },
        )]);

        assert_matches!(
            spec.validate(),
            Err(SecretSetSpecValidationError::UnknownContentEncoding { .. })
        );
    }

    #[test]
    fn validate_accepts_legacy_aes256gcm_variant() {
        use kamu_resources::ResourceValidateSpec;

        // Build a legacy aes256gcm value the same way the backfill SQL does:
        // hex(nonce ‖ ciphertext).
        let hex_value = hex::encode(vec![0u8; SecretCryptor::AES_NONCE_LEN + 4]);
        let spec = make_spec_input([(
            "API_TOKEN",
            Secret {
                value: hex_value,
                content_encoding: Some(CONTENT_ENCODING_AES256GCM.to_string()),
            },
        )]);

        assert!(spec.validate().is_ok());
    }

    #[test]
    fn decrypts_legacy_aes256gcm_encoding() {
        // Produce a real legacy value with the AES encryptor, packed as the
        // backfill SQL would (hex of nonce ‖ ciphertext), and confirm the spec
        // decrypt dispatch reads it back.
        let cryptor = SecretCryptor::try_new(TEST_KEY).unwrap();

        let secret = Secret {
            value: legacy_aes256gcm_hex(b"legacy-secret"),
            content_encoding: Some(CONTENT_ENCODING_AES256GCM.to_string()),
        };

        let decrypted = secret.decrypt_plaintext_bytes(&cryptor).unwrap();
        assert_eq!(decrypted, b"legacy-secret");
    }

    #[test]
    fn decrypting_a_value_that_is_not_utf8_fails_without_revealing_it() {
        let cryptor = SecretCryptor::try_new(TEST_KEY).unwrap();
        let plaintext = b"s3cr3t\xff";
        let secret = Secret {
            value: cryptor.encrypt_to_jwe(plaintext).unwrap(),
            content_encoding: Some(CONTENT_ENCODING_JWE.to_string()),
        };

        let err = secret.decrypt_plaintext(&cryptor).unwrap_err();

        let lossy = String::from_utf8_lossy(plaintext);
        let bytes = format!("{plaintext:?}");
        let byte_list = bytes.trim_start_matches('[').trim_end_matches(']');
        for rendered in [format!("{err:?}"), err.to_string()] {
            assert!(!rendered.contains("s3cr3t"), "{rendered}");
            assert!(!rendered.contains(lossy.as_ref()), "{rendered}");
            assert!(!rendered.contains(byte_list), "{rendered}");
        }
    }

    #[test]
    fn lint_skips_value_length_for_encrypted() {
        use kamu_resources::ResourceLinterSpec;

        // A JWE token can exceed WARNING_SECRET_VALUE_LEN; length checks must not
        // apply to encrypted values (the ciphertext is not user-authored text).
        let long_plaintext = "x".repeat(SecretSetSpecInput::WARNING_SECRET_VALUE_LEN + 1);
        let spec = make_spec_input([("API_TOKEN", jwe_secret(&long_plaintext))]);

        let warnings = spec.lint_warnings();
        assert!(
            warnings
                .iter()
                .all(|w| w.code != SecretSetSpecInput::WARNING_CODE_LONG_SECRET_VALUE)
        );
    }

    /// Encrypt with the legacy AES-GCM scheme and pack as `hex(nonce ‖
    /// ciphertext)` — the exact wire form the backfill migrations emit.
    fn legacy_aes256gcm_hex(plaintext: &[u8]) -> String {
        use crypto_utils::{AesGcmEncryptor, Encryptor};
        let aes = AesGcmEncryptor::try_new(TEST_KEY).unwrap();
        let (ciphertext, nonce) = aes.encrypt_bytes(plaintext).unwrap();
        let mut combined = nonce;
        combined.extend_from_slice(&ciphertext);
        hex::encode(combined)
    }

    #[test]
    fn validate_update_keeps_legacy_name() {
        use kamu_resources::ResourceValidateSpec;

        let legacy = jwe_secret("legacy");
        let current = make_spec_input([("key-1", legacy.clone())]);

        let added = make_spec_input([
            ("key-1", legacy.clone()),
            ("NEW_SECRET", plaintext_value("new")),
        ]);
        assert_matches!(added.validate_update(&current), Ok(()));

        let edited = make_spec_input([("key-1", jwe_secret("edited"))]);
        assert_matches!(edited.validate_update(&current), Ok(()));

        let bad_new_name = make_spec_input([("key-1", legacy), ("key-2", plaintext_value("new"))]);
        assert_matches!(
            bad_new_name.validate_update(&current),
            Err(SecretSetSpecValidationError::InvalidSecretName { name }) if name == "key-2"
        );
    }

    #[test]
    fn validate_update_lets_oversized_set_shrink_but_not_grow() {
        use kamu_resources::ResourceValidateSpec;

        let over_limit = SecretSetSpecInput::MAX_SECRETS + 2;
        let entries = |n: usize| (0..n).map(|i| (format!("SECRET_{i}"), plaintext_value("value")));
        let current = make_spec_input(entries(over_limit));

        assert_matches!(
            make_spec_input(entries(over_limit - 1)).validate_update(&current),
            Ok(())
        );
        assert_matches!(
            make_spec_input(entries(over_limit + 1)).validate_update(&current),
            Err(SecretSetSpecValidationError::TooManySecrets { .. })
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
