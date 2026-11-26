// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;
use std::sync::Arc;

use event_sourcing::LoadError;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::domain::{
    ApplyManifestApplicationDecision,
    ApplyManifestDocumentSource,
    ApplyManifestPlan,
    ApplyManifestPlanningDecision,
    ApplyManifestResult,
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePlanningDecision,
    ApplyResourcePrecondition,
    ApplyResourceUseCase,
    DeclarativeResource,
    DeclarativeResourceState,
    EventSourcedResource,
    RequestResourcesDeletionUseCase,
    Resource,
    ResourceAccountAccess,
    ResourceAccountOperation,
    ResourceDispatcherMeta,
    ResourceEventStore,
    ResourceID,
    ResourceIDNotFoundError,
    ResourceListScope,
    ResourceOperation,
    ResourceOperationError,
    ResourceOperationGuard,
    ResourceOperationRequest,
    ResourceSchemaProvider,
    TypeUri,
};
use crate::{
    ApplyResourceCrudDispatcherError,
    DefaultResourceOperationGuard,
    RequestResourcesDeletionCrudDispatcherError,
    ResourceCrudDispatcher,
    ResourceCrudDispatcherApplyRequest,
    ResourceCrudDispatcherDeletionRequest,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ResourceCrudDispatcher)]
#[dill::meta(ResourceDispatcherMeta {
    schema: R::SCHEMA_STR,
})]
pub struct ResourceCrudDispatcherImpl<R: EventSourcedResource + ResourceSchemaProvider> {
    apply_resource_use_case: Arc<dyn ApplyResourceUseCase<R>>,
    request_resources_deletion_use_case: Arc<dyn RequestResourcesDeletionUseCase<R>>,
    event_store: Arc<ResourceEventStore<R::ResourceState>>,
    maybe_resource_operation_guard: Option<Arc<dyn ResourceOperationGuard<R>>>,
    default_resource_operation_guard: Arc<DefaultResourceOperationGuard>,
}

#[async_trait::async_trait]
impl<R> ResourceCrudDispatcher for ResourceCrudDispatcherImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::Spec: Serialize,
    R::SpecInput: DeserializeOwned,
    R::LifecycleError: Error + Send + Sync + 'static,
{
    fn schema(&self) -> &'static TypeUri {
        R::type_uri()
    }

    async fn plan_apply(
        &self,
        request: ResourceCrudDispatcherApplyRequest,
    ) -> Result<ApplyManifestPlanningDecision, ApplyResourceCrudDispatcherError> {
        let schema = R::type_uri();
        let spec = Self::decode_resource_spec(schema, request.spec)?;

        let plan = self
            .apply_resource_use_case
            .plan(ApplyResourceParams {
                id: request.id,
                headers: request.headers,
                spec,
                provenance: request.provenance,
                account_source: request.account_source,
                access_check: request.access_check,
            })
            .await
            .map_err(ApplyResourceCrudDispatcherError::from)?;

        Self::map_apply_resource_planning_decision(plan).map_err(Into::into)
    }

    async fn apply_with_precondition(
        &self,
        request: ResourceCrudDispatcherApplyRequest,
        precondition: ApplyResourcePrecondition,
    ) -> Result<ApplyManifestApplicationDecision, ApplyResourceCrudDispatcherError> {
        let schema = R::type_uri();
        let spec = Self::decode_resource_spec(schema, request.spec)?;

        let result = self
            .apply_resource_use_case
            .apply_with_precondition(
                ApplyResourceParams {
                    id: request.id,
                    headers: request.headers,
                    spec,
                    provenance: request.provenance,
                    account_source: request.account_source,
                    access_check: request.access_check,
                },
                precondition,
            )
            .await
            .map_err(ApplyResourceCrudDispatcherError::from)?;

        Self::map_apply_resource_application_decision(result).map_err(Into::into)
    }

    async fn request_deletion(
        &self,
        request: ResourceCrudDispatcherDeletionRequest,
    ) -> Result<(), RequestResourcesDeletionCrudDispatcherError> {
        self.request_resources_deletion_use_case
            .execute(request.account_id, request.ids)
            .await
            .map_err(RequestResourcesDeletionCrudDispatcherError::from)
    }

    async fn check_account_access(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        account: &odf::ResourceOwnerHandle,
        operation: ResourceAccountOperation,
    ) -> Result<ResourceAccountAccess, ResourceOperationError> {
        self.operation_guard()
            .check_account(principal, account, operation)
            .await
    }

    async fn check_resource_operations(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        account: &odf::ResourceOwnerHandle,
        operation: ResourceAccountOperation,
        ids: &[ResourceID],
    ) -> Result<Vec<Result<(), ResourceOperationError>>, InternalError> {
        // A resource deleted since its ID was resolved is not found
        let mut loaded = Vec::with_capacity(ids.len());
        for (id, result) in ids.iter().zip(
            R::load_many(ids, self.event_store.as_ref())
                .await
                .int_err()?,
        ) {
            match result {
                Ok(resource) => loaded.push(Ok(resource)),
                Err(LoadError::NotFound(_)) => loaded.push(Err(ResourceOperationError::NotFound(
                    ResourceIDNotFoundError(*id),
                ))),
                Err(err) => return Err(err.int_err()),
            }
        }

        let requests = loaded
            .iter()
            .filter_map(|result| result.as_ref().ok())
            .map(|resource| ResourceOperationRequest {
                account,
                operation: match operation {
                    ResourceAccountOperation::Read => ResourceOperation::Read { resource },
                    ResourceAccountOperation::Delete => ResourceOperation::Delete { resource },
                },
            })
            .collect::<Vec<_>>();

        let mut checked = self
            .operation_guard()
            .check_operations(principal, &requests)
            .await?
            .into_iter();

        Ok(loaded
            .into_iter()
            .map(|result| match result {
                Ok(_) => checked.next().expect("one result per request"),
                Err(err) => Err(err),
            })
            .collect())
    }

    async fn check_list(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        account: &odf::ResourceOwnerHandle,
        scope: &ResourceListScope,
    ) -> Result<(), ResourceOperationError> {
        self.operation_guard()
            .check_operation(
                principal,
                &ResourceOperationRequest {
                    account,
                    operation: ResourceOperation::List { scope },
                },
            )
            .await
    }
}

impl<R: EventSourcedResource + ResourceSchemaProvider> ResourceCrudDispatcherImpl<R> {
    fn decode_resource_spec(
        schema: &TypeUri,
        spec: serde_json::Value,
    ) -> Result<R::SpecInput, ApplyResourceCrudDispatcherError>
    where
        R: EventSourcedResource,
        R::SpecInput: DeserializeOwned,
    {
        serde_json::from_value(spec).map_err(|e| ApplyResourceCrudDispatcherError::InvalidSpec {
            schema: schema.clone(),
            message: e.to_string(),
        })
    }

    fn map_apply_resource_planning_decision(
        decision: ApplyResourcePlanningDecision<R>,
    ) -> Result<ApplyManifestPlanningDecision, InternalError>
    where
        R: ResourceSchemaProvider + DeclarativeResource,
        R::Spec: Serialize,
    {
        Ok(match decision {
            ApplyResourcePlanningDecision::Planned(plan) => {
                let kamu_resources::ApplyResourcePlan {
                    state,
                    action,
                    reconciliation_required,
                    executable,
                    warnings,
                    previous_state,
                    name_pending,
                    ..
                } = plan;

                let resource = Self::typed_resource_state_to_resource(state)?;
                let previous_resource = previous_state
                    .map(Self::typed_resource_state_to_resource)
                    .transpose()?;

                ApplyManifestPlanningDecision::Planned(ApplyManifestPlan {
                    resource,
                    outcome: action.into(),
                    reconciliation_required,
                    executable,
                    warnings,
                    name_pending,
                    // Deliberately not canonicalized here: the facade corrects
                    // `headers.account` after this dispatcher returns, and the
                    // account is part of the canonical manifest.
                    documents: ApplyManifestDocumentSource::Pair {
                        previous: previous_resource,
                    },
                })
            }
            ApplyResourcePlanningDecision::Rejected(rejection) => {
                ApplyManifestPlanningDecision::Rejected(rejection.into())
            }
        })
    }

    fn map_apply_resource_application_decision(
        decision: ApplyResourceApplicationDecision<R>,
    ) -> Result<ApplyManifestApplicationDecision, InternalError>
    where
        R: ResourceSchemaProvider + DeclarativeResource,
        R::Spec: Serialize,
    {
        Ok(match decision {
            ApplyResourceApplicationDecision::Applied(result) => {
                let kamu_resources::ApplyResourceResult {
                    state,
                    outcome,
                    warnings,
                    previous_state,
                    ..
                } = result;
                let resource = Self::typed_resource_state_to_resource(state)?;
                let previous_resource = previous_state
                    .map(Self::typed_resource_state_to_resource)
                    .transpose()?;

                ApplyManifestApplicationDecision::Applied(ApplyManifestResult {
                    resource,
                    outcome,
                    warnings,
                    // See the planning path: canonicalized only after the facade's
                    // `headers.account` fixup.
                    documents: ApplyManifestDocumentSource::Pair {
                        previous: previous_resource,
                    },
                })
            }
            ApplyResourceApplicationDecision::Rejected(rejection) => {
                ApplyManifestApplicationDecision::Rejected(rejection.into())
            }
        })
    }

    fn operation_guard(&self) -> &dyn ResourceOperationGuard<R> {
        match &self.maybe_resource_operation_guard {
            Some(guard) => guard.as_ref(),
            None => self.default_resource_operation_guard.as_ref(),
        }
    }

    fn typed_resource_state_to_resource(state: R::ResourceState) -> Result<Resource, InternalError>
    where
        R: ResourceSchemaProvider + DeclarativeResource,
        R::Spec: Serialize,
    {
        let (_id, headers, spec, status) = state.into_parts();

        Ok(Resource {
            schema: R::type_uri().cheap_clone(),
            headers,
            spec: serde_json::to_value(spec).int_err()?,
            status,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
