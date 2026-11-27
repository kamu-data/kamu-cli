// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use messaging_outbox::Outbox;
use serde::Serialize;
use time_source::SystemTimeSource;

use crate::domain::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePlanningDecision,
    ApplyResourcePrecondition,
    ApplyResourceUseCase,
    ApplyResourceUseCaseError,
    EventSourcedResource,
    GenericResourceQueryService,
    IntoApplyResourceRejection,
    InvariantViolationOf,
    ResourceEventStore,
    ResourceHeadersValidationError,
    ResourceLinterSpec,
    ResourceNameSuffixGenerator,
    ResourceOperationGuard,
    ResourcePlacement,
    ResourceSchemaProvider,
    ResourceSpecFromInput,
    ResourceSpecPreApply,
    ResourceValidateSpec,
    TypedResourceQueryService,
};
use crate::{
    ApplyResourceRunner,
    DefaultResourceOperationGuard,
    ResourceDispatcherFactory,
    ResourcePersistenceService,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ApplyResourceUseCase<R>)]
pub struct ApplyResourceUseCaseImpl<R: EventSourcedResource + ResourceSchemaProvider> {
    generic_resource_query_service: Arc<dyn GenericResourceQueryService>,
    typed_resource_query_service: Arc<dyn TypedResourceQueryService<R>>,
    event_store: Arc<ResourceEventStore<R::ResourceState>>,
    resource_persistence_service: Arc<dyn ResourcePersistenceService<R>>,
    resource_dispatcher_factory: Arc<ResourceDispatcherFactory>,
    maybe_resource_spec_pre_apply: Option<Arc<dyn ResourceSpecPreApply<R>>>,
    maybe_resource_placement: Option<Arc<dyn ResourcePlacement<R>>>,
    maybe_resource_operation_guard: Option<Arc<dyn ResourceOperationGuard<R>>>,
    default_resource_operation_guard: Arc<DefaultResourceOperationGuard>,
    name_suffix_generator: Arc<dyn ResourceNameSuffixGenerator>,
    outbox: Arc<dyn Outbox>,
    time_source: Arc<dyn SystemTimeSource>,
}

impl<R> ApplyResourceUseCaseImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::Spec: Serialize + PartialEq + Clone + ResourceSpecFromInput<R::SpecInput>,
    R::SpecInput: Serialize + Clone + ResourceValidateSpec + ResourceLinterSpec,
    R::LifecycleError: IntoApplyResourceRejection
        + InvariantViolationOf<R::ResourceState>
        + From<ResourceHeadersValidationError>
        + From<<R::SpecInput as ResourceValidateSpec>::ValidationError>,
{
    fn runner(&self) -> ApplyResourceRunner<'_, R> {
        ApplyResourceRunner {
            generic_resource_query_service: self.generic_resource_query_service.as_ref(),
            typed_resource_query_service: self.typed_resource_query_service.as_ref(),
            event_store: self.event_store.as_ref(),
            resource_persistence_service: self.resource_persistence_service.as_ref(),
            resource_dispatcher_factory: self.resource_dispatcher_factory.as_ref(),
            maybe_resource_spec_pre_apply: self.maybe_resource_spec_pre_apply.as_deref(),
            maybe_resource_placement: self.maybe_resource_placement.as_deref(),
            maybe_resource_operation_guard: self.maybe_resource_operation_guard.as_deref(),
            default_resource_operation_guard: self.default_resource_operation_guard.as_ref(),
            name_suffix_generator: self.name_suffix_generator.as_ref(),
            outbox: self.outbox.as_ref(),
            time_source: self.time_source.as_ref(),
        }
    }
}

#[async_trait::async_trait]
impl<R> ApplyResourceUseCase<R> for ApplyResourceUseCaseImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::Spec: Serialize + PartialEq + Clone + ResourceSpecFromInput<R::SpecInput>,
    R::SpecInput: Serialize + Clone + ResourceValidateSpec + ResourceLinterSpec,
    R::LifecycleError: IntoApplyResourceRejection
        + InvariantViolationOf<R::ResourceState>
        + From<ResourceHeadersValidationError>
        + From<<R::SpecInput as ResourceValidateSpec>::ValidationError>,
{
    async fn plan(
        &self,
        params: ApplyResourceParams<R>,
    ) -> Result<ApplyResourcePlanningDecision<R>, ApplyResourceUseCaseError<R>> {
        self.runner().plan(params).await
    }

    async fn apply(
        &self,
        params: ApplyResourceParams<R>,
    ) -> Result<ApplyResourceApplicationDecision<R>, ApplyResourceUseCaseError<R>> {
        self.apply_with_precondition(params, ApplyResourcePrecondition::None)
            .await
    }

    async fn apply_with_precondition(
        &self,
        params: ApplyResourceParams<R>,
        precondition: ApplyResourcePrecondition,
    ) -> Result<ApplyResourceApplicationDecision<R>, ApplyResourceUseCaseError<R>> {
        self.runner().apply(params, precondition).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
