// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{
    ResourceLinterSpec,
    ResourceSpecFromInput,
    ResourceValidateSpec,
    ResourceWarning,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{TaskManifestSpec, TaskResourceSpec};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The spec of a task as it is applied and as it is stored. Apply resolves a
/// [`Manifest`](Self::Manifest) into a [`Canonical`](Self::Canonical) one
/// before anything is stored; a stored spec is always canonical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskResourceSpecInput {
    Manifest(TaskManifestSpec),
    Canonical(TaskResourceSpec),
}

impl TaskResourceSpecInput {
    pub fn kind(&self) -> &str {
        match self {
            Self::Manifest(spec) => &spec.kind,
            Self::Canonical(spec) => spec.kind(),
        }
    }

    /// The target of a prepared spec, which is in the stored form
    pub fn resolved_target(&self) -> Option<&odf::metadata::datasets::DatasetHandle> {
        match self {
            Self::Manifest(_) => None,
            Self::Canonical(spec) => spec.target(),
        }
    }
}

impl Serialize for TaskResourceSpecInput {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Manifest(spec) => spec.serialize(serializer),
            Self::Canonical(spec) => spec.serialize(serializer),
        }
    }
}

/// The stored form is tried first: a manifest that names its target by
/// reference or a service account by name does not read as one
impl<'de> Deserialize<'de> for TaskResourceSpecInput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error as _;

        let value = serde_json::Value::deserialize(deserializer)?;
        if let Ok(spec) = TaskResourceSpec::from_json(value.clone()) {
            return Ok(Self::Canonical(spec));
        }
        TaskManifestSpec::from_json(value)
            .map(Self::Manifest)
            .map_err(D::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceSpecFromInput<TaskResourceSpecInput> for TaskResourceSpec {
    /// Checks only that apply canonicalized the spec: a stored one converts on
    /// every load, whatever rules were added since
    fn try_from_input(input: TaskResourceSpecInput) -> Result<Self, InternalError> {
        match input {
            TaskResourceSpecInput::Canonical(spec) => Ok(spec),
            TaskResourceSpecInput::Manifest(spec) => Err(format!(
                "Task spec of kind '{}' was not canonicalized before it was stored",
                spec.kind
            ))
            .int_err(),
        }
    }

    fn into_input(self) -> TaskResourceSpecInput {
        TaskResourceSpecInput::Canonical(self)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TaskSpecValidationError {
    #[error("Task spec of kind '{kind}' is not in its canonical form")]
    NotCanonical { kind: String },
}

impl ResourceValidateSpec for TaskResourceSpecInput {
    type ValidationError = TaskSpecValidationError;

    /// Accepts only a spec as the pre-apply step prepares it. The rules of its
    /// kind were checked there
    fn validate(&self) -> Result<(), Self::ValidationError> {
        match self {
            Self::Canonical(spec) if spec.common().is_canonical() => Ok(()),
            Self::Canonical(_) | Self::Manifest(_) => Err(TaskSpecValidationError::NotCanonical {
                kind: self.kind().to_string(),
            }),
        }
    }
}

impl ResourceLinterSpec for TaskResourceSpecInput {
    fn lint_warnings(&self) -> Vec<ResourceWarning> {
        Vec::new()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::{assert_eq, assert_matches};
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    fn target() -> odf::DatasetHandle {
        use odf::metadata::auth::{AccountDid, AccountName, ResourceOwnerHandle, User};
        use odf::metadata::datasets::{DatasetDid, DatasetHandle, DatasetKind};
        use odf::metadata::resources::{ResourceID, ResourceName};

        DatasetHandle {
            account: ResourceOwnerHandle {
                r#type: User::type_uri().clone(),
                id: ResourceID::new(Uuid::from_u128(1)),
                did: AccountDid::new_seeded_ed25519(b"alice"),
                name: AccountName::new_unchecked("alice"),
            },
            id: ResourceID::new(Uuid::from_u128(2)),
            did: DatasetDid::new_seeded_ed25519(b"foo"),
            name: ResourceName::new_unchecked("foo"),
            kind: DatasetKind::Root,
        }
    }

    fn stored_target() -> serde_json::Value {
        serde_json::to_value(odf::metadata::serde::yaml::datasets::DatasetHandle::from(
            target(),
        ))
        .unwrap()
    }

    fn parse(value: serde_json::Value) -> Result<TaskResourceSpecInput, serde_json::Error> {
        serde_json::from_value(value)
    }

    #[test]
    fn test_a_stored_spec_reads_back_as_written_with_the_fields_of_its_kind_apart() {
        let stored = json!({
            "kind": "Compaction",
            "name": "c",
            "onNoOp": "Continue",
            "onFailure": "Fail",
            "target": stored_target(),
            "maxSliceRecords": 10,
        });

        let TaskResourceSpecInput::Canonical(spec) = parse(stored.clone()).unwrap() else {
            panic!("a stored spec reads as canonical");
        };
        assert_eq!(spec.kind(), "Compaction");
        assert_eq!(spec.common().name.as_deref(), Some("c"));
        assert_eq!(spec.target(), Some(&target()));
        assert_eq!(
            spec.params(),
            json!({"maxSliceRecords": 10}).as_object().unwrap()
        );
        assert_eq!(serde_json::to_value(&spec).unwrap(), stored);
        assert_eq!(spec.task_kind().as_ref(), "Compaction");
    }

    #[test]
    fn test_a_kamu_kind_queues_under_the_last_segment_of_its_uri() {
        let spec = parse(json!({"kind": "https://kamu.dev/schemas/tasks/v1alpha1/Probe"})).unwrap();
        let TaskResourceSpecInput::Canonical(spec) = spec else {
            panic!("a spec without a target reads as canonical");
        };
        assert_eq!(spec.task_kind().as_ref(), "Probe");
    }

    #[test]
    fn test_a_manifest_names_its_target_by_reference() {
        let manifest = json!({"kind": "Transform", "target": "Dataset:alice/foo", "speed": 1});

        let TaskResourceSpecInput::Manifest(spec) = parse(manifest).unwrap() else {
            panic!("a target by reference reads as a manifest");
        };
        assert_eq!(spec.kind, "Transform");
        assert_eq!(spec.target.unwrap().name.unwrap().as_str(), "foo");
        assert_eq!(spec.params, *json!({"speed": 1}).as_object().unwrap());
    }

    #[test]
    fn test_specs_without_a_valid_kind_or_common_fields_are_rejected() {
        let cases = [
            json!({"target": "Dataset:foo"}),
            json!({"kind": 1}),
            json!({"kind": "Bad Kind"}),
            json!({"kind": "Transform", "target": "Storage:alice/foo"}),
            json!({"kind": "Transform", "onNoOp": "Sometimes"}),
        ];

        for manifest in cases {
            assert!(parse(manifest.clone()).is_err(), "{manifest}");
        }
    }

    #[test]
    fn test_only_a_canonical_spec_is_valid() {
        let canonical = json!({
            "kind": "Transform",
            "target": stored_target(),
            "onNoOp": "Continue",
            "onFailure": "Fail",
        });
        assert_matches!(parse(canonical).unwrap().validate(), Ok(()));

        let cases = [
            json!({"kind": "Transform", "target": stored_target()}),
            json!({"kind": "Transform", "target": "Dataset:foo"}),
        ];
        for spec in cases {
            assert_matches!(
                parse(spec.clone()).unwrap().validate(),
                Err(TaskSpecValidationError::NotCanonical { .. }),
                "{spec}"
            );
        }
    }

    #[test]
    fn test_a_spec_not_canonicalized_does_not_convert() {
        let manifest = parse(json!({"kind": "Transform", "target": "Dataset:foo"})).unwrap();
        assert!(TaskResourceSpec::try_from_input(manifest).is_err());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
