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

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::domain::{
    ApplyManifestApplicationDecision,
    ApplyManifestPlanningDecision,
    ApplyResourceParams,
    ApplyResourcePrecondition,
    ApplyResourceUseCase,
    EventSourcedResource,
    RequestResourcesDeletionUseCase,
    ResourceDispatcherMeta,
    ResourceSchemaProvider,
    TypeUri,
};
use crate::{
    ApplyResourceCrudDispatcherError,
    RequestResourcesDeletionCrudDispatcherError,
    ResourceCrudDispatcher,
    ResourceCrudDispatcherApplyRequest,
    ResourceCrudDispatcherDeletionRequest,
    decode_resource_spec,
    map_apply_resource_application_decision,
    map_apply_resource_planning_decision,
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
        let spec = decode_resource_spec::<R>(schema, request.spec)?;

        let plan = self
            .apply_resource_use_case
            .plan(ApplyResourceParams {
                id: request.id,
                headers: request.headers,
                spec,
            })
            .await
            .map_err(ApplyResourceCrudDispatcherError::from)?;

        map_apply_resource_planning_decision::<R>(plan).map_err(Into::into)
    }

    async fn apply_with_precondition(
        &self,
        request: ResourceCrudDispatcherApplyRequest,
        precondition: ApplyResourcePrecondition,
    ) -> Result<ApplyManifestApplicationDecision, ApplyResourceCrudDispatcherError> {
        let schema = R::type_uri();
        let spec = decode_resource_spec::<R>(schema, request.spec)?;

        let result = self
            .apply_resource_use_case
            .apply_with_precondition(
                ApplyResourceParams {
                    id: request.id,
                    headers: request.headers,
                    spec,
                },
                precondition,
            )
            .await
            .map_err(ApplyResourceCrudDispatcherError::from)?;

        map_apply_resource_application_decision::<R>(result).map_err(Into::into)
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
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
