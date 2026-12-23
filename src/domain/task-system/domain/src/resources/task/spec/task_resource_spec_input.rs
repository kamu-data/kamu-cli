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

use crate::{
    SyncDirection,
    TaskManifestSpec,
    TaskResourceSpec,
    TaskSpecCanonicalizationError,
    WebhookRetrySchedule,
};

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
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Manifest(spec) => spec.kind(),
            Self::Canonical(spec) => spec.kind(),
        }
    }

    /// The dataset reference to resolve: the manifest's, or the identity of a
    /// handle given in full
    pub fn target_ref(&self) -> Option<odf::metadata::datasets::DatasetRef> {
        match self {
            Self::Manifest(spec) => spec.target().cloned(),
            Self::Canonical(spec) => spec.target().cloned().map(Into::into),
        }
    }

    /// The target of a prepared spec, which is in the stored form
    pub fn resolved_target(&self) -> Option<&odf::metadata::datasets::DatasetHandle> {
        match self {
            Self::Manifest(_) => None,
            Self::Canonical(spec) => spec.target(),
        }
    }

    /// The remote endpoint of a sync, with its credentials as references. A
    /// stored spec refers to them by their sets' IDs
    pub fn sync_endpoint(
        &self,
    ) -> Option<(odf::metadata::tasks::SyncEndpointInput, SyncDirection)> {
        match self {
            Self::Manifest(spec) => spec
                .sync_endpoint()
                .map(|(endpoint, direction)| (endpoint.clone(), direction)),
            Self::Canonical(spec) => spec.sync_endpoint().map(|(endpoint, direction)| {
                let endpoint = odf::metadata::tasks::SyncEndpointInput {
                    url: endpoint.url.clone(),
                    auth: endpoint.auth.clone().map(Into::into),
                };
                (endpoint, direction)
            }),
        }
    }

    /// The stored form, before its target is resolved: finish it with
    /// [`TaskResourceSpec::canonicalized`]. Kinds whose other references the
    /// node cannot resolve yet are refused.
    pub fn into_unresolved(self) -> Result<TaskResourceSpec, TaskSpecCanonicalizationError> {
        match self {
            Self::Manifest(spec) => spec.into_unresolved(),
            Self::Canonical(spec) => Ok(spec),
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
                spec.kind()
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
    NotCanonical { kind: &'static str },

    #[error("targetRecordsPerSlice must be at least 1")]
    ZeroRecordsPerSlice,

    #[error(
        "retryPolicy may allow at most {} attempts, and at most {} seconds between them in total",
        WebhookRetrySchedule::MAX_ATTEMPTS,
        WebhookRetrySchedule::MAX_TOTAL_DELAY.as_secs()
    )]
    RetryPolicyOverLimits,
}

impl ResourceValidateSpec for TaskResourceSpecInput {
    type ValidationError = TaskSpecValidationError;

    /// Accepts only a spec as the pre-apply step prepares it
    fn validate(&self) -> Result<(), Self::ValidationError> {
        let spec = match self {
            Self::Canonical(spec) if spec.is_canonical() => spec,
            Self::Canonical(_) | Self::Manifest(_) => {
                return Err(TaskSpecValidationError::NotCanonical { kind: self.kind() });
            }
        };
        match spec {
            TaskResourceSpec::PollingIngest(spec)
                if spec.params.target_records_per_slice == Some(0) =>
            {
                Err(TaskSpecValidationError::ZeroRecordsPerSlice)
            }
            TaskResourceSpec::WebhookDelivery(spec)
                if !WebhookRetrySchedule::new(spec.params.retry_policy.as_ref())
                    .is_within_limits() =>
            {
                Err(TaskSpecValidationError::RetryPolicyOverLimits)
            }
            TaskResourceSpec::PollingIngest(_)
            | TaskResourceSpec::Odf(_)
            | TaskResourceSpec::ResetToMetadata(_)
            | TaskResourceSpec::WebhookDelivery(_)
            | TaskResourceSpec::Probe(_) => Ok(()),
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
    use crate::ProbeParams;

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

    fn parse(value: serde_json::Value) -> Result<TaskResourceSpecInput, serde_json::Error> {
        serde_json::from_value(value)
    }

    /// Canonicalizes a manifest with the test target and checks that the
    /// stored form reads back as itself
    fn canonical_round_trip(manifest: serde_json::Value) -> serde_json::Value {
        let input = parse(manifest).unwrap();
        let has_target = input.target_ref().is_some();
        let canonical = input
            .into_unresolved()
            .unwrap()
            .canonicalized(has_target.then(target))
            .unwrap();
        let stored =
            serde_json::to_value(TaskResourceSpecInput::Canonical(canonical.clone())).unwrap();

        assert_eq!(
            parse(stored.clone()).unwrap(),
            TaskResourceSpecInput::Canonical(canonical),
        );
        stored
    }

    fn stored_target() -> serde_json::Value {
        serde_json::to_value(odf::metadata::serde::yaml::datasets::DatasetHandle::from(
            target(),
        ))
        .unwrap()
    }

    #[test]
    fn test_every_supported_kind_round_trips_into_its_stored_form() {
        let kamu = "https://kamu.dev/schemas/tasks/v1alpha1/";
        let defaults = json!({"onNoOp": "Continue", "onFailure": "Fail"});
        let with_defaults = |mut expected: serde_json::Value| {
            expected
                .as_object_mut()
                .unwrap()
                .extend(defaults.as_object().unwrap().clone());
            expected
        };
        let subscription = Uuid::from_u128(3);

        let cases = [
            (
                json!({"kind": "Transform", "target": "Dataset:alice/foo"}),
                json!({"kind": "Transform", "target": stored_target()}),
            ),
            (
                json!({"kind": "Compaction", "target": {"name": "foo"}, "maxSliceRecords": 10}),
                json!({"kind": "Compaction", "target": stored_target(), "maxSliceRecords": 10}),
            ),
            // Shown in a larger unit only if that does not round it
            (
                json!({"kind": "Compaction", "target": "Dataset:foo", "maxSliceSize": "100MiB"}),
                json!({"kind": "Compaction", "target": stored_target(), "maxSliceSize": "100.0 MiB"}),
            ),
            (
                json!({"kind": "Compaction", "target": "Dataset:foo", "maxSliceSize": "300MB"}),
                json!({"kind": "Compaction", "target": stored_target(), "maxSliceSize": "300000000 B"}),
            ),
            (
                json!({"kind": "Reset", "target": "Dataset:foo"}),
                json!({"kind": "Reset", "target": stored_target(), "ref": "head"}),
            ),
            (
                json!({"kind": "GarbageCollection", "target": "Dataset:foo", "name": "gc"}),
                json!({"kind": "GarbageCollection", "target": stored_target(), "name": "gc"}),
            ),
            (
                json!({"kind": "Verify", "target": "Dataset:foo", "replayTransform": true}),
                json!({"kind": "Verify", "target": stored_target(), "replayTransform": true}),
            ),
            (
                json!({"kind": format!("{kamu}PollingIngest"), "target": "Dataset:foo"}),
                json!({
                    "kind": format!("{kamu}PollingIngest"),
                    "target": stored_target(),
                    "fetchUncacheable": false,
                }),
            ),
            (
                json!({"kind": format!("{kamu}ResetToMetadata"), "target": "Dataset:foo"}),
                json!({"kind": format!("{kamu}ResetToMetadata"), "target": stored_target()}),
            ),
            (
                json!({
                    "kind": format!("{kamu}WebhookDelivery"),
                    "target": "Dataset:foo",
                    "subscription": subscription,
                    "eventType": "DATASET.REF.UPDATED",
                    "payload": {"a": 1},
                    "onFailure": "Continue",
                }),
                json!({
                    "kind": format!("{kamu}WebhookDelivery"),
                    "target": stored_target(),
                    "subscription": subscription,
                    "eventType": "DATASET.REF.UPDATED",
                    "payload": {"a": 1},
                    "onNoOp": "Continue",
                    "onFailure": "Continue",
                }),
            ),
            (
                json!({"kind": "SyncFrom", "target": "Dataset:foo", "source": {"url": "odf+https://a/b"}, "force": true}),
                json!({
                    "kind": "SyncFrom",
                    "target": stored_target(),
                    "source": {"url": "odf+https://a/b"},
                    "force": true,
                }),
            ),
            (
                json!({
                    "kind": "SyncTo",
                    "target": "Dataset:foo",
                    "destination": {"url": "s3://bucket/foo/"},
                    "createIfNotExists": false,
                }),
                json!({
                    "kind": "SyncTo",
                    "target": stored_target(),
                    "destination": {"url": "s3://bucket/foo/"},
                    "createIfNotExists": false,
                }),
            ),
            (
                json!({"kind": format!("{kamu}Probe"), "duration": "20s"}),
                json!({
                    "kind": format!("{kamu}Probe"),
                    "duration": "20s",
                    "outcome": "Success",
                    "recoverable": false,
                }),
            ),
        ];

        for (manifest, expected) in cases {
            let expected = if expected.get("onFailure").is_some() {
                expected
            } else {
                with_defaults(expected)
            };
            assert_eq!(
                canonical_round_trip(manifest.clone()),
                expected,
                "{manifest}"
            );
        }
    }

    #[test]
    fn test_each_kind_queues_under_its_name_and_concurrency_key() {
        let kamu = "https://kamu.dev/schemas/tasks/v1alpha1/";
        let subscription = Uuid::from_u128(3);
        let target_key = target().id.to_string();

        let cases = [
            (
                json!({"kind": "Transform", "target": "Dataset:foo"}),
                "Transform",
                Some(target_key.clone()),
            ),
            (
                json!({"kind": "Verify", "target": "Dataset:foo"}),
                "Verify",
                None,
            ),
            (
                json!({"kind": "SyncFrom", "target": "Dataset:foo", "source": {"url": "odf+https://a/b"}}),
                "SyncFrom",
                Some(target_key.clone()),
            ),
            (
                json!({"kind": "Compaction", "target": "Dataset:foo", "maxSliceRecords": 10}),
                "Compaction",
                Some(target_key.clone()),
            ),
            (
                json!({"kind": "Reset", "target": "Dataset:foo"}),
                "Reset",
                Some(target_key.clone()),
            ),
            (
                json!({"kind": format!("{kamu}ResetToMetadata"), "target": "Dataset:foo"}),
                "ResetToMetadata",
                Some(target_key.clone()),
            ),
            (
                json!({"kind": "GarbageCollection", "target": "Dataset:foo", "name": "gc"}),
                "GarbageCollection",
                Some(target_key.clone()),
            ),
            (
                json!({"kind": format!("{kamu}PollingIngest"), "target": "Dataset:foo"}),
                "PollingIngest",
                Some(target_key),
            ),
            (
                json!({
                    "kind": format!("{kamu}WebhookDelivery"),
                    "target": "Dataset:foo",
                    "subscription": subscription,
                    "eventType": "DATASET.REF.UPDATED",
                    "payload": {},
                }),
                "WebhookDelivery",
                Some(subscription.to_string()),
            ),
            (
                json!({"kind": format!("{kamu}Probe"), "concurrencyKey": "k"}),
                "Probe",
                Some("k".to_string()),
            ),
            (json!({"kind": format!("{kamu}Probe")}), "Probe", None),
            // Each address of a destination has one key
            (
                json!({
                    "kind": "SyncTo",
                    "target": "Dataset:foo",
                    "destination": {"url": "odf+https://Node.Example.com/acme/foo"},
                }),
                "SyncTo",
                Some("odf+https://node.example.com/acme/foo/".to_string()),
            ),
        ];

        for (manifest, task_kind, concurrency_key) in cases {
            let input = parse(manifest).unwrap();
            let has_target = input.target_ref().is_some();
            let spec = input
                .into_unresolved()
                .unwrap()
                .canonicalized(has_target.then(target))
                .unwrap();

            assert_eq!(spec.task_kind().as_ref(), task_kind);
            assert_eq!(
                spec.concurrency_key().map(|key| key.as_ref().to_string()),
                concurrency_key,
                "{task_kind}"
            );
        }
    }

    #[test]
    fn test_canonicalizing_a_stored_spec_again_changes_nothing() {
        let stored = canonical_round_trip(json!({"kind": "Transform", "target": "Dataset:foo"}));
        assert_eq!(canonical_round_trip(stored.clone()), stored);
    }

    #[test]
    fn test_a_manifest_reads_as_written_and_a_stored_spec_as_canonical() {
        assert_matches!(
            parse(json!({"kind": "Transform", "target": "Dataset:alice/foo"})).unwrap(),
            TaskResourceSpecInput::Manifest(_)
        );
        assert_matches!(
            parse(json!({
                "kind": "Transform",
                "target": stored_target(),
                "onNoOp": "Continue",
                "onFailure": "Fail",
            }))
            .unwrap(),
            TaskResourceSpecInput::Canonical(_)
        );
    }

    #[test]
    fn test_a_spec_breaking_the_canonical_rules_is_not_valid() {
        let kamu = "https://kamu.dev/schemas/tasks/v1alpha1/";
        let cases = [
            // No target
            json!({
                "kind": format!("{kamu}PollingIngest"),
                "fetchUncacheable": false,
                "onNoOp": "Continue",
                "onFailure": "Fail",
            }),
            json!({"kind": "Transform", "onNoOp": "Continue", "onFailure": "Fail"}),
            // Defaults not filled
            json!({
                "kind": format!("{kamu}Probe"),
                "onNoOp": "Continue",
                "onFailure": "Fail",
            }),
            // A concurrency key over the limit
            json!({
                "kind": format!("{kamu}Probe"),
                "outcome": "Success",
                "recoverable": false,
                "concurrencyKey": "k".repeat(ProbeParams::MAX_CONCURRENCY_KEY_CHARS + 1),
                "onNoOp": "Continue",
                "onFailure": "Fail",
            }),
            // A service account
            json!({
                "kind": format!("{kamu}Probe"),
                "outcome": "Success",
                "recoverable": false,
                "serviceAccount": "User:bot",
                "onNoOp": "Continue",
                "onFailure": "Fail",
            }),
        ];

        for stored in cases {
            let validated = parse(stored.clone()).map(|spec| spec.validate());
            assert_matches!(
                validated,
                Err(_) | Ok(Err(TaskSpecValidationError::NotCanonical { .. })),
                "{stored}"
            );
        }
    }

    #[test]
    fn test_a_delivery_may_not_wait_long_between_attempts() {
        let delivery = |min_delay| {
            parse(json!({
                "kind": "https://kamu.dev/schemas/tasks/v1alpha1/WebhookDelivery",
                "target": stored_target(),
                "subscription": Uuid::from_u128(3),
                "eventType": "DATASET.REF.UPDATED",
                "payload": {},
                "retryPolicy": {"maxAttempts": 2, "minDelay": min_delay},
                "onNoOp": "Continue",
                "onFailure": "Fail",
            }))
            .unwrap()
        };

        assert_matches!(delivery("1m").validate(), Ok(()));
        assert_matches!(
            delivery("61s").validate(),
            Err(TaskSpecValidationError::RetryPolicyOverLimits)
        );
    }

    #[test]
    fn test_a_stored_spec_failing_validation_still_converts() {
        let stored = parse(json!({
            "kind": "https://kamu.dev/schemas/tasks/v1alpha1/PollingIngest",
            "target": stored_target(),
            "fetchUncacheable": false,
            "targetRecordsPerSlice": 0,
            "onNoOp": "Continue",
            "onFailure": "Fail",
        }))
        .unwrap();
        assert_matches!(
            stored.validate(),
            Err(TaskSpecValidationError::ZeroRecordsPerSlice)
        );
        assert!(TaskResourceSpec::try_from_input(stored).is_ok());
    }

    #[test]
    fn test_a_full_target_handle_without_defaults_is_accepted_on_input() {
        let kamu = "https://kamu.dev/schemas/tasks/v1alpha1/";
        let cases = [
            json!({"kind": "Reset", "target": stored_target()}),
            json!({"kind": format!("{kamu}PollingIngest"), "target": stored_target()}),
            json!({"kind": format!("{kamu}ResetToMetadata"), "target": stored_target()}),
        ];

        for manifest in cases {
            let stored = canonical_round_trip(manifest.clone());
            assert_eq!(stored["target"], stored_target(), "{manifest}");
        }
    }

    #[test]
    fn test_a_probe_duration_over_the_limit_is_refused() {
        let probe = |duration: &str| {
            parse(json!({
                "kind": "https://kamu.dev/schemas/tasks/v1alpha1/Probe",
                "duration": duration,
            }))
            .unwrap()
            .into_unresolved()
            .unwrap()
            .canonicalized(None)
        };

        assert_matches!(
            probe("20000000000s1ns"),
            Err(TaskSpecCanonicalizationError::ProbeDurationTooLong { .. })
        );
        assert_matches!(
            probe("24h1ns"),
            Err(TaskSpecCanonicalizationError::ProbeDurationTooLong { .. })
        );

        let longest = canonical_round_trip(json!({
            "kind": "https://kamu.dev/schemas/tasks/v1alpha1/Probe",
            "duration": "24h",
        }));
        assert_eq!(longest["duration"], json!("1d"));
    }

    #[test]
    fn test_a_probe_concurrency_key_over_the_limit_is_refused() {
        let probe = |chars: usize| {
            parse(json!({
                "kind": "https://kamu.dev/schemas/tasks/v1alpha1/Probe",
                "concurrencyKey": "k".repeat(chars),
            }))
            .unwrap()
            .into_unresolved()
            .unwrap()
            .canonicalized(None)
        };

        assert_matches!(
            probe(ProbeParams::MAX_CONCURRENCY_KEY_CHARS + 1),
            Err(TaskSpecCanonicalizationError::ProbeConcurrencyKeyTooLong { .. })
        );
        assert_matches!(probe(ProbeParams::MAX_CONCURRENCY_KEY_CHARS), Ok(_));
    }

    #[test]
    fn test_a_push_destination_over_the_limit_is_refused() {
        let push = |path_bytes: usize| {
            parse(json!({
                "kind": "SyncTo",
                "target": "Dataset:foo",
                "destination": {"url": format!("https://e.com/{}", "a".repeat(path_bytes))},
            }))
            .unwrap()
            .into_unresolved()
            .unwrap()
            .canonicalized(Some(target()))
        };
        // The scheme, the host and the slashes around the path
        let overhead = "https://e.com//".len();

        assert_matches!(
            push(TaskResourceSpec::MAX_PUSH_DESTINATION_BYTES - overhead + 1),
            Err(TaskSpecCanonicalizationError::PushDestinationTooLong { .. })
        );
        assert_matches!(
            push(TaskResourceSpec::MAX_PUSH_DESTINATION_BYTES - overhead),
            Ok(_)
        );
    }

    #[test]
    fn test_a_reset_of_another_reference_than_the_head_is_refused() {
        let reset = |reference: &str| {
            parse(json!({"kind": "Reset", "target": "Dataset:foo", "ref": reference}))
                .unwrap()
                .into_unresolved()
                .unwrap()
                .canonicalized(Some(target()))
        };

        assert_matches!(reset("head"), Ok(_));
        assert_matches!(
            reset("main"),
            Err(TaskSpecCanonicalizationError::ResetReferenceNotSupported { reference })
                if reference == "main"
        );
    }

    #[test]
    fn test_unknown_kinds_and_fields_are_rejected() {
        let cases = [
            json!({"kind": "Teleport"}),
            json!({"kind": "https://kamu.dev/schemas/tasks/v1alpha1/Teleport"}),
            json!({"kind": "https://acme.com/schemas/tasks/v1/SomeTask"}),
            json!({"kind": "Transform", "target": "Dataset:foo", "speed": 1}),
            json!({"kind": "https://kamu.dev/schemas/tasks/v1alpha1/Probe", "speed": 1}),
            json!({"kind": "https://kamu.dev/schemas/tasks/v1alpha1/Probe", "target": "Dataset:foo"}),
            json!({"target": "Dataset:foo"}),
            json!({"kind": "Transform", "target": "Storage:alice/foo"}),
            // A value reference is an object, with no string shorthand
            json!({
                "kind": "SyncFrom",
                "target": "Dataset:foo",
                "source": {"url": "odf+https://a/b", "auth": {"kind": "Bearer", "token": "remotes/TOKEN"}},
            }),
        ];

        for manifest in cases {
            assert!(parse(manifest.clone()).is_err(), "{manifest}");
        }
    }

    #[test]
    fn test_kinds_the_node_cannot_resolve_yet_are_refused() {
        let cases = [
            json!({"kind": "Ingest", "target": "Dataset:foo", "source": "Source:foo"}),
            json!({"kind": "WebhookCall", "endpoint": "WebhookEndpoint:foo"}),
        ];

        for manifest in cases {
            let expected_kind = manifest["kind"].as_str().unwrap().to_string();
            assert_matches!(
                parse(manifest).unwrap().into_unresolved(),
                Err(TaskSpecCanonicalizationError::KindNotSupported { kind })
                    if kind == expected_kind
            );
        }
    }

    #[test]
    fn test_a_service_account_is_refused() {
        let cases = [
            json!({"kind": "Transform", "target": "Dataset:foo", "serviceAccount": "User:bot"}),
            json!({
                "kind": "https://kamu.dev/schemas/tasks/v1alpha1/Probe",
                "serviceAccount": "User:bot",
            }),
        ];

        for manifest in cases {
            assert_eq!(
                parse(manifest).unwrap().into_unresolved(),
                Err(TaskSpecCanonicalizationError::ServiceAccountNotSupported),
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
