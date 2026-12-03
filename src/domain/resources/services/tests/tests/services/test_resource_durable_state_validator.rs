// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::Utc;
use dill::CatalogBuilder;
use event_sourcing::Aggregate;
use internal_error::InternalError;
use kamu_resources::{
    DeclarativeResource,
    Environment,
    ManagedResource,
    RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI,
    RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI,
    ReconciliationError,
    ResourceAnnotations,
    ResourceDurableStateValidationError,
    ResourceExtensionKind,
    ResourceExtensionResolutionError,
    ResourceID,
    ResourceLabels,
    TypeRef,
};
use kamu_resources_services::register_resource_service_layer;
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    ResourcePersistenceError,
    ResourcePersistenceService,
};
use odf::metadata::resources::{ResourceExtensionType as _, ResourceExtensionValue};

use crate::tests::utils::{
    TestResource,
    TestResourceControllerSpec,
    TestResourceReconcileError,
    TestResourceReconciler,
    TestResourceSpec,
    TestResourceState,
    make_fresh_aggregate,
    make_id,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reconciliation_conditions_pass_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    harness
        .save_with_reconciliation_started_condition("res-started")
        .await
        .unwrap();
    harness
        .save_with_reconciliation_succeeded_conditions("res-ready")
        .await
        .unwrap();
    harness
        .save_with_reconciliation_failed_conditions("res-failed")
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_registered_label_short_name_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .create_with_labels(
            "res-label-alias",
            vec![("environment".parse().unwrap(), serde_json::json!("prod"))],
        )
        .await;

    harness.assert_durable_state_error(
        result,
        &ResourceDurableStateValidationError::NonCanonicalExtensionKey {
            kind: ResourceExtensionKind::Label,
            key: "environment".parse().unwrap(),
        },
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_registered_annotation_short_name_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .create_with_annotations(
            "res-annotation-alias",
            vec![("description".parse().unwrap(), serde_json::json!("desc"))],
        )
        .await;

    harness.assert_durable_state_error(
        result,
        &ResourceDurableStateValidationError::NonCanonicalExtensionKey {
            kind: ResourceExtensionKind::Annotation,
            key: "description".parse().unwrap(),
        },
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_unknown_label_uri_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .create_with_labels(
            "res-unknown-label-uri",
            vec![(
                "https://example.com/schemas/resource/labels/Unknown"
                    .parse()
                    .unwrap(),
                serde_json::json!("prod"),
            )],
        )
        .await;

    harness.assert_durable_state_error(
        result,
        &ResourceDurableStateValidationError::ExtensionResolution(
            ResourceExtensionResolutionError::UnknownUri {
                kind: ResourceExtensionKind::Label,
                uri: "https://example.com/schemas/resource/labels/Unknown"
                    .parse()
                    .unwrap(),
            },
        ),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_registered_label_uri_value_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .create_with_labels(
            "res-invalid-label-value",
            vec![(
                RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI.parse().unwrap(),
                serde_json::json!({ "not": "a string" }),
            )],
        )
        .await;

    harness.assert_invalid_extension_value_error(
        result,
        ResourceExtensionKind::Label,
        &RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI.parse().unwrap(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_unknown_free_form_label_short_name_passes_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    harness
        .create_with_labels(
            "res-free-form-label",
            vec![(
                "env".parse().unwrap(),
                serde_json::json!({ "nested": true }),
            )],
        )
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_short_name_condition_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .save_with_condition(
            "res-short-condition",
            "Ready".parse().unwrap(),
            ResourceDurableStateValidatorHarness::valid_condition_value(),
        )
        .await;

    harness.assert_durable_state_error(
        result,
        &ResourceDurableStateValidationError::NonCanonicalExtensionKey {
            kind: ResourceExtensionKind::Condition,
            key: "Ready".parse().unwrap(),
        },
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_unknown_condition_uri_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .save_with_condition(
            "res-unknown-condition",
            "https://example.com/schemas/resource/conditions/Unknown"
                .parse()
                .unwrap(),
            ResourceDurableStateValidatorHarness::valid_condition_value(),
        )
        .await;

    harness.assert_durable_state_error(
        result,
        &ResourceDurableStateValidationError::ExtensionResolution(
            ResourceExtensionResolutionError::UnknownUri {
                kind: ResourceExtensionKind::Condition,
                uri: "https://example.com/schemas/resource/conditions/Unknown"
                    .parse()
                    .unwrap(),
            },
        ),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_stored_state_that_no_longer_validates_does_not_block_other_writes() {
    let harness = ResourceDurableStateValidatorHarness::new();
    let mut resource = harness
        .stored_with_condition(
            "res-invalid-stored",
            "https://example.com/schemas/resource/conditions/Unknown"
                .parse()
                .unwrap(),
            ResourceDurableStateValidatorHarness::valid_condition_value(),
        )
        .await;

    harness.save_reconciliation_start(&mut resource).await;
    harness.save_deletion_request(&mut resource).await;
    harness.save_deletion_completion(&mut resource).await;

    assert!(resource.headers().deleted_at.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_malformed_condition_value_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .save_with_condition(
            "res-malformed-condition",
            RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI
                .parse()
                .unwrap(),
            serde_json::json!({ "code": "internal-error" }),
        )
        .await;

    harness.assert_invalid_extension_value_error(
        result,
        ResourceExtensionKind::Condition,
        &RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI
            .parse()
            .unwrap(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_typed_label_under_another_types_key_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .create_with_typed_label(
            "res-misplaced-typed-label",
            RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI.parse().unwrap(),
            ResourceExtensionValue::condition(
                ReconciliationError::from_json(
                    ResourceDurableStateValidatorHarness::valid_condition_value(),
                )
                .unwrap(),
            ),
        )
        .await;

    harness.assert_misplaced_typed_value_error(
        result,
        ResourceExtensionKind::Label,
        &RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI.parse().unwrap(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_typed_label_of_another_label_type_fails_durable_state_guard() {
    // Its JSON is a valid `Environment`, so only the type of the value tells
    // it does not belong under that key
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .create_with_typed_label(
            "res-other-label-type",
            RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI.parse().unwrap(),
            ResourceExtensionValue::label(OtherStringLabel("prod".to_string())),
        )
        .await;

    harness.assert_misplaced_typed_value_error(
        result,
        ResourceExtensionKind::Label,
        &RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI.parse().unwrap(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_typed_condition_under_another_types_key_fails_durable_state_guard() {
    let harness = ResourceDurableStateValidatorHarness::new();

    let result = harness
        .save_with_condition(
            "res-misplaced-typed-condition",
            RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI
                .parse()
                .unwrap(),
            ResourceExtensionValue::label(Environment::parse(&serde_json::json!("prod")).unwrap()),
        )
        .await;

    harness.assert_misplaced_typed_value_error(
        result,
        ResourceExtensionKind::Condition,
        &RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI
            .parse()
            .unwrap(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A string label of a type no schema registers
#[derive(Debug, Clone, PartialEq)]
struct OtherStringLabel(String);

impl odf::metadata::resources::ResourceExtensionType for OtherStringLabel {
    fn type_uri_str() -> &'static str {
        "https://test.kamu.dev/schemas/test/v1/labels/OtherString"
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        Ok(serde_json::Value::String(self.0.clone()))
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value).map(Self)
    }
}

impl odf::metadata::resources::ResourceLabelType for OtherStringLabel {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseResourceServiceHarness, base)]
struct ResourceDurableStateValidatorHarness {
    base: BaseResourceServiceHarness,
    catalog: dill::Catalog,
    account_handle: odf::ResourceOwnerHandle,
}

impl ResourceDurableStateValidatorHarness {
    fn new() -> Self {
        let base = BaseResourceServiceHarness::new();

        let mut b = CatalogBuilder::new_chained(base.catalog());
        register_resource_service_layer::<TestResourceControllerSpec>(&mut b);
        b.add::<TestResourceReconciler>();

        Self {
            base,
            catalog: b.build(),
            account_handle: odf::ResourceOwnerHandle::new_test("test"),
        }
    }

    fn persistence_svc(&self) -> Arc<dyn ResourcePersistenceService<TestResource>> {
        self.catalog.get_one().unwrap()
    }

    async fn load(&self, id: &ResourceID) -> TestResource {
        BaseResourceServiceHarness::load_resource(&self.catalog, id).await
    }

    fn assert_durable_state_error(
        &self,
        result: Result<(), ResourcePersistenceError>,
        expected: &ResourceDurableStateValidationError,
    ) {
        pretty_assertions::assert_matches!(
            result,
            Err(ResourcePersistenceError::InvalidDurableState(err)) if err == *expected
        );
    }

    fn assert_invalid_extension_value_error(
        &self,
        result: Result<(), ResourcePersistenceError>,
        expected_kind: ResourceExtensionKind,
        expected_key: &TypeRef,
    ) {
        pretty_assertions::assert_matches!(
            result,
            Err(ResourcePersistenceError::InvalidDurableState(
                ResourceDurableStateValidationError::InvalidExtensionValue { kind, key, .. }
            )) if kind == expected_kind && key == *expected_key
        );
    }

    /// The value is rejected by the check that a typed value sits under the
    /// key of its own type
    fn assert_misplaced_typed_value_error(
        &self,
        result: Result<(), ResourcePersistenceError>,
        expected_kind: ResourceExtensionKind,
        expected_key: &TypeRef,
    ) {
        pretty_assertions::assert_matches!(
            result,
            Err(ResourcePersistenceError::InvalidDurableState(
                ResourceDurableStateValidationError::InvalidExtensionValue { kind, key, error }
            )) if kind == expected_kind
                && key == *expected_key
                && error.to_string().contains("holds a value of type")
        );
    }

    fn valid_condition_value() -> serde_json::Value {
        serde_json::json!({ "code": "internal-error", "message": "Internal error" })
    }

    async fn create_with_labels(
        &self,
        name: &str,
        labels: Vec<(TypeRef, serde_json::Value)>,
    ) -> Result<(), ResourcePersistenceError> {
        let labels = labels.into_iter().map(|(k, v)| (k, v.into())).collect();
        let mut agg = self.make_fresh_aggregate_with_metadata(name, labels, Vec::new());
        self.create_and_revert_on_error(&mut agg).await
    }

    /// A label set with a typed value, as code holding the value would set it
    async fn create_with_typed_label(
        &self,
        name: &str,
        key: TypeRef,
        value: ResourceExtensionValue,
    ) -> Result<(), ResourcePersistenceError> {
        let mut agg = self.make_fresh_aggregate_with_metadata(name, vec![(key, value)], Vec::new());
        self.create_and_revert_on_error(&mut agg).await
    }

    async fn create_with_annotations(
        &self,
        name: &str,
        annotations: Vec<(TypeRef, serde_json::Value)>,
    ) -> Result<(), ResourcePersistenceError> {
        let annotations = annotations
            .into_iter()
            .map(|(k, v)| (k, v.into()))
            .collect();
        let mut agg = self.make_fresh_aggregate_with_metadata(name, Vec::new(), annotations);
        self.create_and_revert_on_error(&mut agg).await
    }

    async fn save_with_reconciliation_started_condition(
        &self,
        name: &str,
    ) -> Result<(), ResourcePersistenceError> {
        let mut agg = self.create_and_load(name).await;
        agg.try_mark_reconciliation_started(Utc::now(), agg.headers().status_generation)
            .unwrap();
        self.persistence_svc().save(&mut agg).await
    }

    async fn save_with_reconciliation_succeeded_conditions(
        &self,
        name: &str,
    ) -> Result<(), ResourcePersistenceError> {
        let mut agg = self.create_and_load(name).await;
        agg.try_mark_reconciliation_started(Utc::now(), agg.headers().status_generation)
            .unwrap();
        agg.try_mark_reconciliation_succeeded(
            Utc::now(),
            agg.headers().generation,
            agg.headers().status_generation,
        )
        .unwrap();
        self.persistence_svc().save(&mut agg).await
    }

    async fn save_with_reconciliation_failed_conditions(
        &self,
        name: &str,
    ) -> Result<(), ResourcePersistenceError> {
        let mut agg = self.create_and_load(name).await;
        agg.try_mark_reconciliation_started(Utc::now(), agg.headers().status_generation)
            .unwrap();
        let err = TestResourceReconcileError::Internal(InternalError::new("test failure"));
        agg.try_mark_reconciliation_failed(
            Utc::now(),
            agg.headers().generation,
            agg.headers().status_generation,
            &err,
        )
        .unwrap();
        self.persistence_svc().save(&mut agg).await
    }

    async fn save_with_condition(
        &self,
        name: &str,
        key: TypeRef,
        value: impl Into<ResourceExtensionValue>,
    ) -> Result<(), ResourcePersistenceError> {
        let mut agg = self.create_and_load(name).await;
        let mut status = agg.status().clone();
        status.conditions.entries.insert(key, value.into());
        agg.try_update_status(Utc::now(), agg.headers().status_generation, status)
            .unwrap();
        self.persistence_svc().save(&mut agg).await
    }

    async fn save_many(&self, resource: &mut TestResource) -> Result<(), ResourcePersistenceError> {
        self.persistence_svc()
            .save_many(std::slice::from_mut(resource))
            .await
    }

    async fn save_reconciliation_start(&self, resource: &mut TestResource) {
        resource
            .try_mark_reconciliation_started(Utc::now(), resource.headers().status_generation)
            .unwrap();
        self.save_many(resource).await.unwrap();
    }

    async fn save_deletion_request(&self, resource: &mut TestResource) {
        resource.try_request_deletion(Utc::now()).unwrap();
        self.save_many(resource).await.unwrap();
    }

    async fn save_deletion_completion(&self, resource: &mut TestResource) {
        resource.try_complete_deletion(Utc::now()).unwrap();
        self.save_many(resource).await.unwrap();
    }

    /// A resource whose stored status carries a condition the durable-state
    /// guard would reject if it were written now
    async fn stored_with_condition(
        &self,
        name: &str,
        key: TypeRef,
        value: serde_json::Value,
    ) -> TestResource {
        let agg = self.create_and_load(name).await;
        let mut snapshot =
            <TestResource as kamu_resources::EventSourcedResource>::make_resource_snapshot(&agg)
                .unwrap();
        snapshot
            .status
            .as_mut()
            .unwrap()
            .conditions
            .entries
            .insert(key, value.into());
        let state = TestResourceState::try_from(snapshot.clone()).unwrap();
        let last_event_id = snapshot.last_event_id.unwrap();
        TestResource(Aggregate::from_stored_snapshot(
            snapshot.id,
            last_event_id,
            state,
        ))
    }

    async fn create_and_load(&self, name: &str) -> TestResource {
        let (id, mut agg) = make_fresh_aggregate(self.account_handle.clone(), name);
        self.persistence_svc().create(&mut agg).await.unwrap();
        self.load(&id).await
    }

    async fn create_and_revert_on_error(
        &self,
        agg: &mut TestResource,
    ) -> Result<(), ResourcePersistenceError> {
        let result = self.persistence_svc().create(agg).await;
        if result.is_err() {
            kamu_resources::EventSourcedResource::revert(agg);
        }
        result
    }

    fn make_fresh_aggregate_with_metadata(
        &self,
        name: &str,
        labels: Vec<(TypeRef, ResourceExtensionValue)>,
        annotations: Vec<(TypeRef, ResourceExtensionValue)>,
    ) -> TestResource {
        let id = make_id();
        let mut headers =
            BaseResourceServiceHarness::make_headers_input(self.account_handle.clone(), name);
        headers.labels = Some(ResourceLabels {
            entries: labels.into_iter().collect(),
        });
        headers.annotations = Some(ResourceAnnotations {
            entries: annotations.into_iter().collect(),
        });

        TestResource::try_create(
            Utc::now(),
            id,
            headers,
            TestResourceSpec {
                value: name.to_string(),
            },
        )
        .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
