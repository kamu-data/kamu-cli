// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use crate::{
    InvalidOwnerReferenceError,
    MAX_OWNER_REFERENCES,
    ResourceAnnotations,
    ResourceLabels,
    ResourceName,
    ResourceRef,
    ResourceValidateHeaders,
    TypeRef,
    TypeUri,
    account_handle_from_input,
    validate_owner_reference,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type ResourceHeadersInput = odf::metadata::resources::ResourceHeadersInput;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait ResourceHeadersInputExt {
    /// Headers of an apply. `name` may be omitted: an existing resource keeps
    /// its name and a new one gets a generated name, if its type
    /// [generates names](crate::DeclarativeResource::GENERATES_NAMES)
    fn try_new(
        account: Option<odf::metadata::auth::ResourceOwnerRef>,
        name: Option<&str>,
        labels: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
        annotations: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
    ) -> Result<Self, ResourceHeadersValidationError>
    where
        Self: Sized;

    /// Parses a name as the headers of an apply take it
    fn parse_name(name: &str) -> Result<ResourceName, ResourceHeadersValidationError>;

    /// The headers with the name `name`, whatever their own name is
    fn with_name(self, name: ResourceName) -> Self;

    /// The DID of `account`. Panics if it has none, which the headers an
    /// [`ApplyResourceUseCase`](crate::ApplyResourceUseCase) takes never lack:
    /// their account is resolved
    fn resolved_account_id(&self) -> &odf::AccountID;

    /// `account`. Panics if it is absent, which it never is in the headers of
    /// an apply (see [`Self::resolved_account_id`])
    fn resolved_account(&self) -> &odf::metadata::auth::ResourceOwnerRef;

    /// `account` as a handle. Panics unless it is fully resolved: a type URI,
    /// ID, DID and name, as in the headers of an apply (see
    /// [`Self::resolved_account_id`])
    fn resolved_account_handle(&self) -> odf::ResourceOwnerHandle;

    /// The headers with owner references, which are validated
    fn try_with_owner_references(
        self,
        owner_references: Vec<ResourceRef>,
    ) -> Result<Self, ResourceHeadersValidationError>
    where
        Self: Sized;
}

impl ResourceHeadersInputExt for ResourceHeadersInput {
    fn try_new(
        account: Option<odf::metadata::auth::ResourceOwnerRef>,
        name: Option<&str>,
        labels: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
        annotations: Vec<(TypeRef, odf::metadata::resources::ResourceExtensionValue)>,
    ) -> Result<Self, ResourceHeadersValidationError> {
        let name = name.map(Self::parse_name).transpose()?;

        let labels = ResourceLabels {
            entries: entries_to_map(labels, ResourceHeaderField::Labels)?,
        };
        let annotations = ResourceAnnotations {
            entries: entries_to_map(annotations, ResourceHeaderField::Annotations)?,
        };
        validate_entry_counts(Some(&labels), Some(&annotations))?;

        Ok(Self {
            id: None,
            account,
            name,
            labels: Some(labels),
            annotations: Some(annotations),
            owner_references: None,
        })
    }

    fn parse_name(name: &str) -> Result<ResourceName, ResourceHeadersValidationError> {
        if name.is_empty() {
            return Err(ResourceHeadersValidationError::EmptyName);
        }

        let name = name
            .parse()
            .map_err(|_| ResourceHeadersValidationError::InvalidName {
                name: name.to_string(),
            })?;
        validate_name(&name)?;

        Ok(name)
    }

    fn with_name(self, name: ResourceName) -> Self {
        Self {
            name: Some(name),
            ..self
        }
    }

    fn resolved_account_id(&self) -> &odf::AccountID {
        self.resolved_account()
            .did
            .as_ref()
            .expect("resource headers must carry a resolved account by apply time")
    }

    fn resolved_account(&self) -> &odf::metadata::auth::ResourceOwnerRef {
        self.account
            .as_ref()
            .expect("resource headers must carry a resolved account by apply time")
    }

    fn resolved_account_handle(&self) -> odf::ResourceOwnerHandle {
        account_handle_from_input(self.account.as_ref())
    }

    fn try_with_owner_references(
        self,
        owner_references: Vec<ResourceRef>,
    ) -> Result<Self, ResourceHeadersValidationError> {
        validate_owner_references(&owner_references)?;

        Ok(Self {
            owner_references: Some(owner_references),
            ..self
        })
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

pub const MAX_LABELS: usize = 64;
pub const MAX_ANNOTATIONS: usize = 128;

impl ResourceValidateHeaders for ResourceHeadersInput {
    type ValidationError = ResourceHeadersValidationError;

    /// The name is required: an apply that leaves it to the type generates it
    /// before the headers are recorded
    fn validate(&self) -> Result<(), Self::ValidationError> {
        let Some(name) = &self.name else {
            return Err(ResourceHeadersValidationError::EmptyName);
        };
        validate_name(name)?;
        validate_entry_counts(self.labels.as_ref(), self.annotations.as_ref())?;
        validate_owner_references(self.owner_references.as_deref().unwrap_or_default())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn validate_name(name: &ResourceName) -> Result<(), ResourceHeadersValidationError> {
    if name.is_empty() {
        return Err(ResourceHeadersValidationError::EmptyName);
    }

    if name.len() > ResourceName::MAX_LEN {
        return Err(ResourceHeadersValidationError::NameTooLong {
            actual: name.len(),
            max: ResourceName::MAX_LEN,
        });
    }

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn validate_entry_counts(
    labels: Option<&ResourceLabels>,
    annotations: Option<&ResourceAnnotations>,
) -> Result<(), ResourceHeadersValidationError> {
    if let Some(labels) = labels
        && labels.entries.len() > MAX_LABELS
    {
        return Err(ResourceHeadersValidationError::TooManyLabels {
            actual: labels.entries.len(),
            max: MAX_LABELS,
        });
    }

    if let Some(annotations) = annotations
        && annotations.entries.len() > MAX_ANNOTATIONS
    {
        return Err(ResourceHeadersValidationError::TooManyAnnotations {
            actual: annotations.entries.len(),
            max: MAX_ANNOTATIONS,
        });
    }

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn validate_owner_references(
    owner_references: &[ResourceRef],
) -> Result<(), ResourceHeadersValidationError> {
    if owner_references.len() > MAX_OWNER_REFERENCES {
        return Err(ResourceHeadersValidationError::TooManyOwnerReferences {
            actual: owner_references.len(),
            max: MAX_OWNER_REFERENCES,
        });
    }

    for owner_reference in owner_references {
        validate_owner_reference(owner_reference).map_err(InvalidOwnerReferenceError::from)?;
    }

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum ResourceHeadersValidationError {
    #[error("resource name is required: resources of type '{schema}' do not get generated names")]
    MissingName { schema: TypeUri },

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

    #[error("too many owner references: got {actual}, max is {max}")]
    TooManyOwnerReferences { actual: usize, max: usize },

    #[error("invalid owner reference: {0}")]
    InvalidOwnerReference(#[from] InvalidOwnerReferenceError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_matches;

    use super::*;
    use crate::ResourceID;

    fn account() -> odf::metadata::auth::ResourceOwnerRef {
        odf::metadata::auth::ResourceOwnerRef {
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
            Some("n"),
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
    fn accepts_omitted_name_but_not_an_empty_one() {
        let headers = ResourceHeadersInput::try_new(Some(account()), None, vec![], vec![]).unwrap();
        assert_eq!(headers.name, None);

        assert_matches!(
            ResourceHeadersInput::try_new(Some(account()), Some(""), vec![], vec![]),
            Err(ResourceHeadersValidationError::EmptyName)
        );
    }

    #[test]
    fn parse_name_rejects_invalid_and_over_long_names() {
        let over_long = "a".repeat(ResourceName::MAX_LEN + 1);
        let cases = [
            ("my_name", "invalid resource name 'my_name'".to_string()),
            ("my name", "invalid resource name 'my name'".to_string()),
            (
                "-leading-dash",
                "invalid resource name '-leading-dash'".to_string(),
            ),
            ("trailing.", "invalid resource name 'trailing.'".to_string()),
            (
                over_long.as_str(),
                format!(
                    "resource name is too long: got {}, max is {}",
                    ResourceName::MAX_LEN + 1,
                    ResourceName::MAX_LEN
                ),
            ),
        ];

        for (name, expected_error) in cases {
            let error = ResourceHeadersInput::parse_name(name).unwrap_err();
            assert_eq!(error.to_string(), expected_error, "{name}");
        }

        assert_matches!(
            ResourceHeadersInput::parse_name("my_name"),
            Err(ResourceHeadersValidationError::InvalidName { .. })
        );
        assert_matches!(
            ResourceHeadersInput::parse_name(&over_long),
            Err(ResourceHeadersValidationError::NameTooLong { .. })
        );
        assert_matches!(
            ResourceHeadersInput::parse_name(&over_long[1..]),
            Ok(name) if name.len() == ResourceName::MAX_LEN
        );
    }

    #[test]
    fn rejects_duplicate_label_key() {
        let result = ResourceHeadersInput::try_new(
            Some(account()),
            Some("n"),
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
            Some("n"),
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

        let result = ResourceHeadersInput::try_new(Some(account()), Some("n"), labels, vec![]);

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

        let result = ResourceHeadersInput::try_new(Some(account()), Some("n"), vec![], annotations);

        assert_matches!(
            result,
            Err(ResourceHeadersValidationError::TooManyAnnotations { actual, max })
                if actual == MAX_ANNOTATIONS + 1
                    && max == MAX_ANNOTATIONS
        );
    }

    #[test]
    fn rejects_too_many_owner_references() {
        let owner_references = vec![
            ResourceRef {
                id: Some(ResourceID::new(uuid::Uuid::new_v4())),
                ..ResourceRef::default()
            };
            MAX_OWNER_REFERENCES + 1
        ];

        let result = ResourceHeadersInput::try_new(Some(account()), Some("n"), vec![], vec![])
            .unwrap()
            .try_with_owner_references(owner_references);
        assert_matches!(
            result,
            Err(ResourceHeadersValidationError::TooManyOwnerReferences { actual, max })
                if actual == MAX_OWNER_REFERENCES + 1 && max == MAX_OWNER_REFERENCES
        );
    }

    #[test]
    fn accepts_arbitrarily_large_label_value() {
        // Values can be arbitrarily complex JSON — no size limit is enforced.
        let large_value = serde_json::json!("x".repeat(100_000));

        let headers = ResourceHeadersInput::try_new(
            Some(account()),
            Some("n"),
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
