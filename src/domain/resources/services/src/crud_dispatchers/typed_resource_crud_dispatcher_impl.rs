// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use crate::domain::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePlanningDecision,
    ApplyResourcePrecondition,
    ApplyResourceUseCase,
    ApplyResourceUseCaseError,
    EventSourcedResource,
    RequestResourcesDeletionError,
    RequestResourcesDeletionUseCase,
    ResourceID,
    TypedResourceCrudDispatcher,
    TypedResourceQueryError,
    TypedResourceQueryService,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The typed CRUD dispatcher of `R`, registered with its service layer
#[dill::component(pub)]
#[dill::interface(dyn TypedResourceCrudDispatcher<R>)]
pub struct TypedResourceCrudDispatcherImpl<R: EventSourcedResource> {
    typed_resource_query_service: Arc<dyn TypedResourceQueryService<R>>,
    apply_resource_use_case: Arc<dyn ApplyResourceUseCase<R>>,
    request_resources_deletion_use_case: Arc<dyn RequestResourcesDeletionUseCase<R>>,
}

#[async_trait::async_trait]
impl<R: EventSourcedResource> TypedResourceCrudDispatcher<R>
    for TypedResourceCrudDispatcherImpl<R>
{
    async fn get_state_by_id(
        &self,
        account_id: odf::AccountID,
        id: &ResourceID,
    ) -> Result<R::ResourceState, TypedResourceQueryError> {
        self.typed_resource_query_service
            .get_state_by_id(account_id, id)
            .await
    }

    async fn plan_apply(
        &self,
        params: ApplyResourceParams<R>,
    ) -> Result<ApplyResourcePlanningDecision<R>, ApplyResourceUseCaseError<R>> {
        self.apply_resource_use_case.plan(params).await
    }

    async fn apply_with_precondition(
        &self,
        params: ApplyResourceParams<R>,
        precondition: ApplyResourcePrecondition,
    ) -> Result<ApplyResourceApplicationDecision<R>, ApplyResourceUseCaseError<R>> {
        self.apply_resource_use_case
            .apply_with_precondition(params, precondition)
            .await
    }

    async fn request_deletion(
        &self,
        account_id: odf::AccountID,
        ids: Vec<ResourceID>,
    ) -> Result<(), RequestResourcesDeletionError> {
        self.request_resources_deletion_use_case
            .execute(account_id, ids)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
