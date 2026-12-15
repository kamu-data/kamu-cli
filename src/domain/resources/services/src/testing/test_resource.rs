// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;

use event_sourcing::*;
use internal_error::InternalError;
use kamu_resources::*;
use serde::{Deserialize, Serialize};

use crate::testing::{
    TestResourceReconcilerProvider,
    TestStageCondition,
    register_test_condition_schema_dispatchers,
    token_values,
};
use crate::{SimpleResourceControllerSpec, register_resource_service_layer};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceSpec
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TestResourceSpec {
    pub value: String,
}

kamu_resources::declare_identity_resource_spec_from_input!(TestResourceSpec);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TestResourceSpecValidationError {
    #[error("value must not be empty")]
    EmptyValue,
}

impl ResourceValidateSpec for TestResourceSpec {
    type ValidationError = TestResourceSpecValidationError;

    fn validate(&self) -> Result<(), Self::ValidationError> {
        if self.value.is_empty() {
            return Err(TestResourceSpecValidationError::EmptyValue);
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceLinterSpec for TestResourceSpec {
    fn lint_warnings(&self) -> Vec<ResourceWarning> {
        let mut warnings = Vec::new();
        if self.value.len() > 64 {
            warnings.push(ResourceWarning {
                code: "value_too_long".to_string(),
                path: Some("spec.value".to_string()),
                message: "value exceeds recommended length".to_string(),
            });
        }
        warnings
    }
}

// TestResourceStateModel
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TestResourceStateModel;

impl ResourceStateModel for TestResourceStateModel {
    type Spec = TestResourceSpec;
    type SpecInput = TestResourceSpec;
    type State = TestResourceState;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceState
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type TestResourceState = EventSourcedResourceState<TestResourceStateModel>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceLifecycleError
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TestResourceLifecycleError {
    #[error(transparent)]
    HeadersValidation(#[from] ResourceHeadersValidationError),

    #[error(transparent)]
    SpecValidation(#[from] TestResourceSpecValidationError),

    #[error("resource invariant violation: {0}")]
    InvariantViolation(Box<ProjectionError<TestResourceState>>),

    #[error(transparent)]
    StatusConflict(#[from] ResourceStatusConflictError),

    #[error(transparent)]
    DeletionInProgress(#[from] ResourceDeletionInProgressError),

    #[error(transparent)]
    SpecChangeRejected(#[from] ResourceSpecChangeRejectedError),
}

kamu_resources::impl_resource_lifecycle_error!(TestResourceLifecycleError, TestResourceState);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceReconcileError
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TestResourceReconcileError {
    #[error(transparent)]
    ConcurrentModification(event_sourcing::ConcurrentModificationError),

    #[error(transparent)]
    Internal(#[from] InternalError),

    /// Fails every reconciliation of the spec, so retrying does not help
    #[error("Spec rejected: {0}")]
    Rejected(String),
}

pub const TEST_RECONCILIATION_ERROR_CODE_REJECTED: &str = "test-rejected";

impl ResourceReconcileError for TestResourceReconcileError {
    fn code(&self) -> &'static str {
        match self {
            Self::ConcurrentModification(_) => RECONCILIATION_ERROR_CODE_CONCURRENT_MODIFICATION,
            Self::Internal(_) => RECONCILIATION_ERROR_CODE_INTERNAL_ERROR,
            Self::Rejected(_) => TEST_RECONCILIATION_ERROR_CODE_REJECTED,
        }
    }

    fn user_message(&self) -> String {
        match self {
            Self::ConcurrentModification(_) => {
                "Resource was modified concurrently during reconciliation.".to_owned()
            }
            Self::Internal(e) => format!("Internal error: {e}"),
            Self::Rejected(reason) => format!("Spec rejected: {reason}"),
        }
    }

    fn is_transient(&self) -> bool {
        match self {
            Self::ConcurrentModification(_) | Self::Internal(_) => true,
            Self::Rejected(_) => false,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResource
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Aggregate, Debug)]
pub struct TestResource(pub Aggregate<TestResourceState, ResourceEventStore<TestResourceState>>);

impl TestResource {
    /// A spec value `staged:<stage>` starts the resource with that
    /// `TestStage` condition
    const STAGED_VALUE_PREFIX: &'static str = "staged:";

    /// A spec value with this prefix may only be changed to another one with it
    const LOCKED_VALUE_PREFIX: &'static str = "locked:";

    /// The `TestStage` a resource never leaves, as a task never leaves
    /// `Finished`
    pub const FINAL_STAGE: &'static str = "done";
}

impl ResourceSchemaProvider for TestResource {
    const SCHEMA_STR: &'static str = "https://test.kamu.dev/schemas/test/v1/TestResource";

    fn type_uri() -> &'static TypeUri {
        static TEST_RESOURCE_SCHEMA: LazyLock<TypeUri> =
            LazyLock::new(|| TypeUri::new_unchecked(TestResource::SCHEMA_STR));
        &TEST_RESOURCE_SCHEMA
    }
}

impl DeclarativeResource for TestResource {
    type Spec = TestResourceSpec;
    type SpecInput = TestResourceSpec;
    type ResourceState = TestResourceState;

    const GENERATES_NAMES: bool = true;

    /// The DID of a `target:` token
    const TARGET_DATASET_ID: Option<TargetDatasetIdFn<TestResourceSpec>> = Some(|spec| {
        let did = token_values(spec, "target").next()?;
        Some(odf::DatasetID::from_did_str(did).expect("a `target:` token holds a dataset DID"))
    });

    fn validate_spec_change(
        current: &Self::Spec,
        new: &Self::Spec,
    ) -> Result<(), ResourceSpecChangeRejectedError> {
        if current.value.starts_with(Self::LOCKED_VALUE_PREFIX)
            && !new.value.starts_with(Self::LOCKED_VALUE_PREFIX)
        {
            return Err(ResourceSpecChangeRejectedError::new("value is locked"));
        }
        Ok(())
    }
}

impl ResourceStatusRules for TestResource {
    fn initial_conditions(spec: &TestResourceSpec) -> ResourceConditions {
        let mut conditions = empty_resource_conditions();
        if let Some(stage) = spec.value.strip_prefix(Self::STAGED_VALUE_PREFIX) {
            conditions.set(TestStageCondition::new(stage));
        }
        conditions
    }

    fn validate_status_change(
        old: &ResourceStatus,
        new: &ResourceStatus,
    ) -> Result<(), ResourceStatusChangeRejectedError> {
        let old_stage = TestStageCondition::of(&old.conditions);
        if old_stage.as_deref() == Some(Self::FINAL_STAGE)
            && TestStageCondition::of(&new.conditions) != old_stage
        {
            return Err(ResourceStatusChangeRejectedError::new(format!(
                "stage '{}' is final",
                Self::FINAL_STAGE
            )));
        }
        Ok(())
    }
}

impl ResourcePresentation for TestResource {
    const PRESENTATION: ResourcePresentationDefinition = ResourcePresentationDefinition::new(
        ResourceSelectorName::new_unchecked_static("testresources"),
        &[],
        &[ResourceListColumnDefinition {
            key: "value",
            header: "Value",
            data_type: ResourceListColumnDataType::String,
            visibility: ResourceListColumnVisibility::Default,
        }],
    );

    fn list_column_values(state: &Self::ResourceState) -> Vec<ResourceListColumnValueView> {
        vec![ResourceListColumnValueView {
            key: "value".to_string(),
            value: ResourceListColumnValue::String(state.spec().value.clone()),
        }]
    }
}

kamu_resources::impl_event_sourced_resource!(
    resource = TestResource,
    reconcile_error = TestResourceReconcileError,
    lifecycle_error = TestResourceLifecycleError,
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceAppendingPreApply
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TestResourceAppendingPreApply {
    pub suffix: String,
}

#[async_trait::async_trait]
impl ResourceSpecPreApply<TestResource> for TestResourceAppendingPreApply {
    async fn pre_apply(
        &self,
        mut new_spec: TestResourceSpec,
        _context: ResourceSpecPreApplyContext<'_, TestResource>,
    ) -> Result<ResourceSpecPreApplyOutcome<TestResource>, InternalError> {
        if !new_spec.value.ends_with(&self.suffix) {
            new_spec.value.push_str(&self.suffix);
        }
        Ok(ResourceSpecPreApplyOutcome::Prepared(new_spec))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceClearingPreApply
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TestResourceClearingPreApply;

#[async_trait::async_trait]
impl ResourceSpecPreApply<TestResource> for TestResourceClearingPreApply {
    async fn pre_apply(
        &self,
        mut new_spec: TestResourceSpec,
        _context: ResourceSpecPreApplyContext<'_, TestResource>,
    ) -> Result<ResourceSpecPreApplyOutcome<TestResource>, InternalError> {
        new_spec.value.clear();
        Ok(ResourceSpecPreApplyOutcome::Prepared(new_spec))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Service layer
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the main lifecycle controller of `TestResource`
pub struct TestResourceControllerSpec;

impl SimpleResourceControllerSpec for TestResourceControllerSpec {
    type Resource = TestResource;

    const NAME: &'static str = "test-resource-simple-controller";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Everything the type needs to be served beside the real ones, reconciled by
/// a stub
pub fn register_test_resource(catalog_builder: &mut dill::CatalogBuilder) {
    register_resource_service_layer::<TestResourceControllerSpec>(catalog_builder);
    register_test_condition_schema_dispatchers(catalog_builder);
    TestResourceReconcilerProvider::Stub.embed_into_catalog(catalog_builder);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
