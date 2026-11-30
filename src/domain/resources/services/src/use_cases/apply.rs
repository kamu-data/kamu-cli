// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use messaging_outbox::Outbox;
use serde::Serialize;
use time_source::SystemTimeSource;

use crate::domain::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePlanningDecision,
    ApplyResourcePrecondition,
    ApplyResourceRejection,
    ApplyResourceUseCase,
    ApplyResourceUseCaseError,
    DeclarativeResource,
    EventSourcedResource,
    GenericResourceQueryService,
    IntoApplyResourceRejection,
    InvariantViolationOf,
    ResourceAggregateLoader,
    ResourceHeadersValidationError,
    ResourceLinterSpec,
    ResourceLoadError,
    ResourcePersistenceService,
    ResourceSchemaProvider,
    ResourceSpecFromInput,
    ResourceSpecSanitizer,
    ResourceValidateSpec,
    SanitizeSpecOutcome,
    TypedResourceQueryService,
};
use crate::{ApplyResourcePlanExecutor, ApplyResourcePlanner, PlannedApplyResourceDecision};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ApplyResourceUseCase<R>)]
pub struct ApplyResourceUseCaseImpl<R: EventSourcedResource + ResourceSchemaProvider> {
    generic_resource_query_service: Arc<dyn GenericResourceQueryService>,
    typed_resource_query_service: Arc<dyn TypedResourceQueryService<R>>,
    resource_aggregate_loader: Arc<dyn ResourceAggregateLoader<R>>,
    resource_persistence_service: Arc<dyn ResourcePersistenceService<R>>,
    resource_spec_sanitizer: Option<Arc<dyn ResourceSpecSanitizer<R>>>,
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
    /// `headers.account` must already be a resolved by
    /// the time it reaches `plan`/`apply` — resolving an id/name selector is
    /// the caller's responsibility (via the facade's
    /// `ResourceAccountResolver`, or by threading an already-known handle, as
    /// `DatasetEnvVarMutationAdapterImpl` does). This is enforced here rather
    /// than silently trusted, since the event-sourced projector downstream is
    /// pure/sync and cannot resolve accounts itself.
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

    /// Runs the optional sanitizer and surfaces sanitizer-level
    /// business rejections before planning.
    async fn sanitize_params(
        &self,
        params: ApplyResourceParams<R>,
    ) -> Result<SanitizeParamsOutcome<R>, ApplyResourceUseCaseError<R>> {
        // If no sanitizer is provided, return the original params
        let Some(sanitizer) = &self.resource_spec_sanitizer else {
            return Ok(SanitizeParamsOutcome::Sanitized(params));
        };

        // Find the resource UID if not provided
        let maybe_resource_id = match params.id {
            Some(id) => Some(id),
            None => {
                let account_id = params
                    .headers
                    .account
                    .as_ref()
                    .and_then(|a| a.did.as_ref())
                    .expect("resource headers account must be resolved by this point");

                self.generic_resource_query_service
                    .find_resource_id_by_name(account_id, R::type_uri(), &params.headers.name)
                    .await
                    .map_err(ApplyResourceUseCaseError::Internal)?
            }
        };

        // Load the current spec if the resource exists to provide it to the sanitizer for
        // comparison
        let current_spec = if let Some(id) = maybe_resource_id {
            self.typed_resource_query_service
                .ensure_resource_id_matches_type(&id)
                .await
                .map_err(ApplyResourceUseCaseError::from)?;

            let resource = self
                .resource_aggregate_loader
                .load(&id)
                .await
                .map_err(ResourceLoadError)
                .map_err(ApplyResourceUseCaseError::LoadFailed)?;

            Some(R::spec(&resource).clone())
        } else {
            None
        };

        // Sanitize the new spec using the current spec for comparison
        let outcome = sanitizer
            .sanitize_new_spec(params.spec, current_spec.as_ref())
            .await
            .map_err(ApplyResourceUseCaseError::Internal)?;

        let spec = match outcome {
            SanitizeSpecOutcome::Sanitized(spec) => spec,
            SanitizeSpecOutcome::Rejected(rejection) => {
                return Ok(SanitizeParamsOutcome::Rejected(rejection));
            }
        };

        Ok(SanitizeParamsOutcome::Sanitized(ApplyResourceParams {
            spec,
            ..params
        }))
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
        let params = match self.sanitize_params(params).await? {
            SanitizeParamsOutcome::Sanitized(params) => params,
            SanitizeParamsOutcome::Rejected(rejection) => {
                return Ok(ApplyResourcePlanningDecision::Rejected(rejection));
            }
        };

        let planner = ApplyResourcePlanner::<R>::new(
            self.generic_resource_query_service.as_ref(),
            self.typed_resource_query_service.as_ref(),
            self.resource_aggregate_loader.as_ref(),
            self.time_source.as_ref(),
        );

        planner.plan(params).await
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
        let params = match self.sanitize_params(params).await? {
            SanitizeParamsOutcome::Sanitized(params) => params,
            SanitizeParamsOutcome::Rejected(rejection) => {
                return Ok(ApplyResourceApplicationDecision::Rejected(rejection));
            }
        };

        let planner = ApplyResourcePlanner::<R>::new(
            self.generic_resource_query_service.as_ref(),
            self.typed_resource_query_service.as_ref(),
            self.resource_aggregate_loader.as_ref(),
            self.time_source.as_ref(),
        );
        let plan = planner.plan_internal(params, precondition).await?;

        let plan = match plan {
            PlannedApplyResourceDecision::Planned(plan) => plan,
            PlannedApplyResourceDecision::Rejected(rejection) => {
                return Ok(ApplyResourceApplicationDecision::Rejected(rejection));
            }
        };

        let executor = ApplyResourcePlanExecutor::<R>::new(
            self.generic_resource_query_service.as_ref(),
            self.typed_resource_query_service.as_ref(),
            self.resource_aggregate_loader.as_ref(),
            self.resource_persistence_service.as_ref(),
            self.outbox.as_ref(),
            self.time_source.as_ref(),
        );

        executor.execute(plan, precondition).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Outcome of running a resource's sanitizer over `ApplyResourceParams`
/// (before planning). Named rather than a nested `Result` so both `plan` and
/// `apply` can match on it directly.
enum SanitizeParamsOutcome<R: DeclarativeResource> {
    Sanitized(ApplyResourceParams<R>),
    Rejected(ApplyResourceRejection),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
