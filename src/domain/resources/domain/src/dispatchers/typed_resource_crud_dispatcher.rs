// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePlanningDecision,
    ApplyResourcePrecondition,
    ApplyResourceUseCaseError,
    EventSourcedResource,
    RequestResourcesDeletionError,
    ResourceID,
    TypedResourceQueryError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Create, read, update and delete of resources of type `R`, for callers that
/// know the type: specs and states stay typed and never pass through JSON.
///
/// [`crate::ResourceCrudDispatcher`] is the counterpart for callers that know
/// only a schema string, such as manifest apply, and is built on this one.
#[async_trait::async_trait]
pub trait TypedResourceCrudDispatcher<R: EventSourcedResource>: Send + Sync {
    /// The resource as stored, when `account_id` owns it
    async fn get_state_by_id(
        &self,
        account_id: odf::AccountID,
        id: &ResourceID,
    ) -> Result<R::ResourceState, TypedResourceQueryError>;

    async fn plan_apply(
        &self,
        params: ApplyResourceParams<R>,
    ) -> Result<ApplyResourcePlanningDecision<R>, ApplyResourceUseCaseError<R>>;

    /// See [`crate::ApplyResourceUseCase::apply_with_precondition`].
    async fn apply_with_precondition(
        &self,
        params: ApplyResourceParams<R>,
        precondition: ApplyResourcePrecondition,
    ) -> Result<ApplyResourceApplicationDecision<R>, ApplyResourceUseCaseError<R>>;

    async fn request_deletion(
        &self,
        account_id: odf::AccountID,
        ids: Vec<ResourceID>,
    ) -> Result<(), RequestResourcesDeletionError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
