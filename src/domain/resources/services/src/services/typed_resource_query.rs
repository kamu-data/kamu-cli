// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;
use std::sync::Arc;

use database_common::PaginationOpts;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use tokio_stream::StreamExt;

use crate::domain::{
    DeclarativeResource,
    ResolvedResourceLabelFilter,
    ResourceHeadersExt,
    ResourceID,
    ResourceIDNotFoundError,
    ResourceLabelFilterPredicate,
    ResourceQuery,
    ResourceRawEventQuery,
    ResourceRepository,
    ResourceSchemaProvider,
    ResourceScope,
    ResourceSearchFilter,
    ResourceSnapshot,
    ResourceTypeMismatchError,
    ResourceTypeQuery,
    ResourceVisibility,
    TypedResourceQueryError,
    TypedResourceQueryService,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn TypedResourceQueryService<R>)]
pub struct TypedResourceQueryServiceImpl<R: DeclarativeResource + ResourceSchemaProvider> {
    resource_repository: Arc<dyn ResourceRepository>,
    _phantom: PhantomData<fn() -> R>,
}

impl<R> TypedResourceQueryServiceImpl<R>
where
    R: DeclarativeResource + ResourceSchemaProvider,
{
    fn type_mismatch(resource_snapshot: &ResourceSnapshot) -> TypedResourceQueryError {
        ResourceTypeMismatchError::new(
            resource_snapshot.id,
            R::type_uri().cheap_clone(),
            resource_snapshot.schema.clone(),
        )
        .into()
    }
}

#[async_trait::async_trait]
impl<R> TypedResourceQueryService<R> for TypedResourceQueryServiceImpl<R>
where
    R: DeclarativeResource + ResourceSchemaProvider,
{
    async fn ensure_resource_id_matches_type(
        &self,
        id: &ResourceID,
    ) -> Result<(), TypedResourceQueryError> {
        let snapshot = self
            .resource_repository
            .find_resource_snapshot_by_id(id)
            .await?
            .filter(|snapshot| !snapshot.headers.is_deleted())
            .ok_or(ResourceIDNotFoundError(*id))?;

        if snapshot.schema != *R::type_uri() {
            return Err(Self::type_mismatch(&snapshot));
        }
        Ok(())
    }

    async fn get_state_by_id(
        &self,
        account_id: odf::AccountID,
        id: &ResourceID,
    ) -> Result<R::ResourceState, TypedResourceQueryError> {
        let query = ResourceRawEventQuery {
            schema: R::type_uri().cheap_clone(),
            id: *id,
        };
        // The query is by schema, so a resource of another type is not found
        let Some(resource_snapshot) = self
            .resource_repository
            .find_resource_snapshot(&query)
            .await?
        else {
            return Err(ResourceIDNotFoundError(*id).into());
        };

        if resource_snapshot.headers.account.did != account_id {
            return Err(ResourceIDNotFoundError(*id).into());
        }

        R::ResourceState::try_from(resource_snapshot).map_err(TypedResourceQueryError::Internal)
    }

    async fn list_states(
        &self,
        account_id: odf::AccountID,
        pagination: PaginationOpts,
        label_filter: ResolvedResourceLabelFilter,
        query: Option<ResourceQuery>,
    ) -> Result<Vec<R::ResourceState>, InternalError> {
        // A type scope carries the filter as one conjunction of label pairs
        let label_pairs = ResourceLabelFilterPredicate::flatten_conjunction(&label_filter)
            .int_err()?
            .into_iter()
            .map(|(key, value)| (key.clone(), value.to_owned()))
            .collect::<Vec<_>>();

        let scope = ResourceScope::Types(vec![ResourceTypeQuery {
            schema: R::type_uri().cheap_clone(),
            query,
            account_id: None,
            label_pairs,
        }]);

        let mut resource_snapshots_stream = self.resource_repository.list_resource_snapshots(
            &account_id,
            &scope,
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            pagination,
        );

        let mut resource_states = Vec::new();
        while let Some(resource_snapshot) = resource_snapshots_stream.next().await {
            let resource_snapshot = resource_snapshot?;

            if resource_snapshot.schema != *R::type_uri() {
                return Err(Self::type_mismatch(&resource_snapshot).int_err());
            }

            resource_states.push(R::ResourceState::try_from(resource_snapshot)?);
        }

        Ok(resource_states)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
