// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use odf::metadata::auth;

use crate::{ResourceValidateHeaders, TypeRef};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type ResourceHeadersInput = odf::metadata::resources::ResourceHeadersInput;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait ResourceHeadersInputExt {
    /// Removes a label, if present. Spares read-modify-write callers an
    /// `Option` dance, since `into_input` always populates `labels`.
    fn remove_label(&mut self, key: &TypeRef);

    fn try_new(
        account: Option<auth::ResourceOwnerRef>,
        name: &str,
        labels: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
        annotations: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
    ) -> Result<Self, ResourceHeadersValidationError>
    where
        Self: Sized;
}

impl ResourceHeadersInputExt for ResourceHeadersInput {
    fn remove_label(&mut self, key: &TypeRef) {
        if let Some(labels) = self.labels.as_mut() {
            labels.entries.remove(key);
        }
    }

    fn try_new(
        account: Option<auth::ResourceOwnerRef>,
        name: &str,
        labels: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
        annotations: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
    ) -> Result<Self, ResourceHeadersValidationError> {
        if name.is_empty() {
            return Err(ResourceHeadersValidationError::EmptyName);
        }

        let name = name
            .parse()
            .map_err(|_| ResourceHeadersValidationError::InvalidName {
                name: name.to_string(),
            })?;

        let headers = Self {
            id: None,
            account,
            name,
            labels: Some(odf::metadata::resources::ResourceLabels {
                entries: entries_to_map(labels, ResourceHeaderField::Labels)?,
            }),
            annotations: Some(odf::metadata::resources::ResourceAnnotations {
                entries: entries_to_map(annotations, ResourceHeaderField::Annotations)?,
            }),
            owner_references: None,
        };

        headers.validate()?;

        Ok(headers)
    }
}

fn entries_to_map(
    entries: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
    field: ResourceHeaderField,
) -> Result<
    BTreeMap<TypeRef, odf::metadata::resources::ResourceExtensionValue>,
    ResourceHeadersValidationError,
> {
    let mut map = BTreeMap::new();

    for (key, value) in entries {
        if map.insert(key.clone(), value).is_some() {
            return Err(match field {
                ResourceHeaderField::Labels => ResourceHeadersValidationError::DuplicateLabelKey {
                    key: key.to_string(),
                },
                ResourceHeaderField::Annotations => {
                    ResourceHeadersValidationError::DuplicateAnnotationKey {
                        key: key.to_string(),
                    }
                }
            });
        }
    }

    Ok(map)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy)]
enum ResourceHeaderField {
    Labels,
    Annotations,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const MAX_NAME_LEN: usize = 128;
pub const MAX_LABELS: usize = 64;
pub const MAX_ANNOTATIONS: usize = 128;

impl ResourceValidateHeaders for ResourceHeadersInput {
    type ValidationError = ResourceHeadersValidationError;

    fn validate(&self) -> Result<(), Self::ValidationError> {
        if self.name.is_empty() {
            return Err(ResourceHeadersValidationError::EmptyName);
        }

        if self.name.len() > MAX_NAME_LEN {
            return Err(ResourceHeadersValidationError::NameTooLong {
                actual: self.name.len(),
                max: MAX_NAME_LEN,
            });
        }

        if let Some(labels) = &self.labels
            && labels.entries.len() > MAX_LABELS
        {
            return Err(ResourceHeadersValidationError::TooManyLabels {
                actual: labels.entries.len(),
                max: MAX_LABELS,
            });
        }

        if let Some(annotations) = &self.annotations
            && annotations.entries.len() > MAX_ANNOTATIONS
        {
            return Err(ResourceHeadersValidationError::TooManyAnnotations {
                actual: annotations.entries.len(),
                max: MAX_ANNOTATIONS,
            });
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum ResourceHeadersValidationError {
    #[error("resource name must not be empty")]
    EmptyName,

    #[error("resource name is too long: got {actual}, max is {max}")]
    NameTooLong { actual: usize, max: usize },

    #[error("invalid resource name '{name}'")]
    InvalidName { name: String },

    #[error("too many labels: got {actual}, max is {max}")]
    TooManyLabels { actual: usize, max: usize },

    #[error("duplicate label key '{key}'")]
    DuplicateLabelKey { key: String },

    #[error("too many annotations: got {actual}, max is {max}")]
    TooManyAnnotations { actual: usize, max: usize },

    #[error("duplicate annotation key '{key}'")]
    DuplicateAnnotationKey { key: String },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_matches;

    use super::*;

    fn account() -> auth::ResourceOwnerRef {
        auth::ResourceOwnerRef {
            r#type: None,
            id: None,
            did: Some(odf::AccountID::new_seeded_ed25519(b"test-account")),
            name: None,
        }
    }

    fn entry(
        key: &str,
        value: serde_json::Value,
    ) -> (TypeRef, odf::metadata::resources::ResourceExtensionValue) {
        (key.parse().unwrap(), value.into())
    }

    #[test]
    fn accepts_short_name_and_full_uri_keys_with_nested_values() {
        let headers = ResourceHeadersInput::try_new(
            Some(account()),
            "n",
            vec![
                entry("env", serde_json::json!("prod")),
                entry(
                    "https://opendatafabric.org/schemas/labels/v1/Team",
                    serde_json::json!({ "name": "data-platform", "oncall": ["a", "b"] }),
                ),
            ],
            vec![entry(
                "owner",
                serde_json::json!("https://github.com/open-data-fabric"),
            )],
        )
        .unwrap();

        assert_eq!(headers.labels.unwrap().entries.len(), 2);
        assert_eq!(headers.annotations.unwrap().entries.len(), 1);
    }

    #[test]
    fn rejects_duplicate_label_key() {
        let result = ResourceHeadersInput::try_new(
            Some(account()),
            "n",
            vec![
                entry("env", serde_json::json!("prod")),
                entry("env", serde_json::json!("staging")),
            ],
            vec![],
        );

        assert_matches!(
            result,
            Err(ResourceHeadersValidationError::DuplicateLabelKey { key }) if key == "env"
        );
    }

    #[test]
    fn rejects_duplicate_annotation_key() {
        let result = ResourceHeadersInput::try_new(
            Some(account()),
            "n",
            vec![],
            vec![
                entry("owner", serde_json::json!("a")),
                entry("owner", serde_json::json!("b")),
            ],
        );

        assert_matches!(
            result,
            Err(ResourceHeadersValidationError::DuplicateAnnotationKey { key }) if key == "owner"
        );
    }

    #[test]
    fn rejects_too_many_labels() {
        let labels = (0..=MAX_LABELS)
            .map(|i| entry(&format!("label{i}"), serde_json::json!(i)))
            .collect();

        let result = ResourceHeadersInput::try_new(Some(account()), "n", labels, vec![]);

        assert_matches!(
            result,
            Err(ResourceHeadersValidationError::TooManyLabels { actual, max })
                if actual == MAX_LABELS + 1 && max == MAX_LABELS
        );
    }

    #[test]
    fn rejects_too_many_annotations() {
        let annotations = (0..=MAX_ANNOTATIONS)
            .map(|i| entry(&format!("annotation{i}"), serde_json::json!(i)))
            .collect();

        let result = ResourceHeadersInput::try_new(Some(account()), "n", vec![], annotations);

        assert_matches!(
            result,
            Err(ResourceHeadersValidationError::TooManyAnnotations { actual, max })
                if actual == MAX_ANNOTATIONS + 1
                    && max == MAX_ANNOTATIONS
        );
    }

    #[test]
    fn accepts_arbitrarily_large_label_value() {
        // Values can be arbitrarily complex JSON — no size limit is enforced.
        let large_value = serde_json::json!("x".repeat(100_000));

        let headers = ResourceHeadersInput::try_new(
            Some(account()),
            "n",
            vec![entry("big", large_value.clone())],
            vec![],
        )
        .unwrap();

        assert_eq!(
            headers.labels.unwrap().entries.get(&"big".parse().unwrap()),
            Some(&large_value.into())
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
