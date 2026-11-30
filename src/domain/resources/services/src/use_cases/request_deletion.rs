// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;
use std::sync::Arc;

use crate::domain::{
    EventSourcedResource,
    GenericResourceQueryService,
    RequestResourcesDeletionError,
    RequestResourcesDeletionUseCase,
    ResourceID,
    ResourceLifecyclePrimitives,
    ResourceNotOwnedByAccountError,
    ResourceSchemaProvider,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn RequestResourcesDeletionUseCase<R>)]
pub struct RequestResourcesDeletionUseCaseImpl<R: EventSourcedResource + ResourceSchemaProvider> {
    generic_resource_query_service: Arc<dyn GenericResourceQueryService>,
    lifecycle_primitives: Arc<dyn ResourceLifecyclePrimitives<R>>,
}

#[async_trait::async_trait]
impl<R> RequestResourcesDeletionUseCase<R> for RequestResourcesDeletionUseCaseImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::LifecycleError: std::fmt::Display,
{
    async fn execute(
        &self,
        account_id: odf::AccountID,
        ids: Vec<ResourceID>,
    ) -> Result<(), RequestResourcesDeletionError> {
        let unique_ids = ids
            .into_iter()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();

        let outcome = self
            .generic_resource_query_service
            .find_owned_snapshots(&account_id, R::type_uri(), &unique_ids)
            .await
            .map_err(RequestResourcesDeletionError::Internal)?;

        if let Some(&id) = outcome.access_denied.first() {
            return Err(RequestResourcesDeletionError::Access(
                odf::AccessError::Unauthorized(
                    ResourceNotOwnedByAccountError {
                        id,
                        resource_type: R::type_uri(),
                    }
                    .into(),
                ),
            ));
        }

        let owned_resource_ids = outcome
            .found
            .into_iter()
            .map(|snapshot| snapshot.id)
            .collect::<Vec<_>>();

        self.lifecycle_primitives
            .request_deletion(&owned_resource_ids)
            .await?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
