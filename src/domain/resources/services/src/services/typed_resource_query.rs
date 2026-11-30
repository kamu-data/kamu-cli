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
    ResourceID,
    ResourceIDNotFoundError,
    ResourceLabelFilterPredicate,
    ResourceQuery,
    ResourceRawEventQuery,
    ResourceRepository,
    ResourceSchemaProvider,
    ResourceScope,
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
    async fn load_snapshot_by_id(
        &self,
        id: &ResourceID,
    ) -> Result<ResourceSnapshot, TypedResourceQueryError> {
        let snapshot = self
            .resource_repository
            .find_resource_snapshot_by_id(id)
            .await?
            .ok_or(ResourceIDNotFoundError(*id))?;

        if snapshot.schema != *R::type_uri() {
            return Err(ResourceTypeMismatchError::new(
                *id,
                R::type_uri().cheap_clone(),
                snapshot.schema,
            )
            .into());
        }

        Ok(snapshot)
    }

    async fn get_snapshot_by_query(
        &self,
        id: &ResourceID,
    ) -> Result<Option<ResourceSnapshot>, InternalError> {
        let query = ResourceRawEventQuery {
            schema: R::type_uri().cheap_clone(),
            id: *id,
        };

        self.resource_repository
            .find_resource_snapshot(&query)
            .await
    }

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
        self.load_snapshot_by_id(id).await.map(|_| ())
    }

    async fn get_state_by_id(
        &self,
        account_id: odf::AccountID,
        id: &ResourceID,
    ) -> Result<R::ResourceState, TypedResourceQueryError> {
        let Some(resource_snapshot) = self.get_snapshot_by_query(id).await? else {
            return Err(ResourceIDNotFoundError(*id).into());
        };

        if resource_snapshot.headers.account.did != account_id {
            return Err(ResourceIDNotFoundError(*id).into());
        }

        if resource_snapshot.schema != *R::type_uri() {
            return Err(Self::type_mismatch(&resource_snapshot));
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
        // The filter rides inside the scope now, so flatten it onto the single
        // row this builds.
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
