// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use event_sourcing::EventStore;
use internal_error::InternalError;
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
    ResourceHeadersValidationError,
    ResourceLinterSpec,
    ResourceNameSuffixGenerator,
    ResourceSchemaProvider,
    ResourceSpecFromInput,
    ResourceSpecSanitizer,
    ResourceValidateSpec,
    TypedResourceQueryService,
};
use crate::{
    ApplyResourcePlanExecutor,
    ApplyResourcePlanner,
    PlannedApplyResourceDecision,
    ResourcePersistenceService,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ApplyResourceUseCase<R>)]
pub struct ApplyResourceUseCaseImpl<R: EventSourcedResource + ResourceSchemaProvider> {
    generic_resource_query_service: Arc<dyn GenericResourceQueryService>,
    typed_resource_query_service: Arc<dyn TypedResourceQueryService<R>>,
    event_store: Arc<dyn EventStore<R::ResourceState>>,
    resource_persistence_service: Arc<dyn ResourcePersistenceService<R>>,
    resource_spec_sanitizer: Option<Arc<dyn ResourceSpecSanitizer<R>>>,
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
    /// `headers.account` must arrive fully resolved: resolving an id or name
    /// selector is the caller's job (the facade's `ResourceAccountResolver`,
    /// or a handle the caller already has). Checked rather than trusted,
    /// since the projector downstream is synchronous and cannot resolve
    /// accounts itself.
    fn ensure_params_account_resolved(
        params: &ApplyResourceParams<R>,
    ) -> Result<(), ApplyResourceUseCaseError<R>> {
        match &params.headers.account {
            Some(odf::metadata::auth::ResourceOwnerRef {
                r#type: Some(_),
                id: Some(_),
                did: Some(_),
                name: Some(_),
            }) => Ok(()),
            other => Err(ApplyResourceUseCaseError::Internal(InternalError::new(
                format!(
                    "resource headers must carry a resolved account handle by the time it reaches \
                     the apply use case, got: {other:?}"
                ),
            ))),
        }
    }

    fn planner(&self) -> ApplyResourcePlanner<'_, R> {
        ApplyResourcePlanner::new(
            self.generic_resource_query_service.as_ref(),
            self.typed_resource_query_service.as_ref(),
            self.event_store.as_ref(),
            self.resource_spec_sanitizer.as_deref(),
            self.name_suffix_generator.as_ref(),
            self.time_source.as_ref(),
        )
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
        Self::ensure_params_account_resolved(&params)?;
        self.planner().plan(params).await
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
        Self::ensure_params_account_resolved(&params)?;
        let planner = self.planner();
        let plan = planner.plan_internal(params, precondition).await?;

        let plan = match plan {
            PlannedApplyResourceDecision::Planned(plan) => plan,
            PlannedApplyResourceDecision::Rejected(rejection) => {
                return Ok(ApplyResourceApplicationDecision::Rejected(rejection));
            }
        };

        let executor = ApplyResourcePlanExecutor::new(
            planner,
            self.resource_persistence_service.as_ref(),
            self.outbox.as_ref(),
        );

        executor.execute(plan, precondition).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
