// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use database_common::PaginationOpts;
use internal_error::InternalError;

use crate::domain::{
    FindOwnedResourceError,
    FindOwnedSnapshotsOutcome,
    GenericResourceQueryService,
    ResourceHandleRow,
    ResourceHeadersExt,
    ResourceID,
    ResourceName,
    ResourceNotOwnedByAccountError,
    ResourceRawEventQuery,
    ResourceRepository,
    ResourceScope,
    ResourceSearchFilter,
    ResourceSnapshot,
    ResourceSummaryRow,
    ResourceTypeMismatchError,
    ResourceVisibility,
    TypeUri,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn GenericResourceQueryService)]
pub struct GenericResourceQueryServiceImpl {
    resource_repository: Arc<dyn ResourceRepository>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl GenericResourceQueryService for GenericResourceQueryServiceImpl {
    async fn allocate_id(&self) -> Result<ResourceID, InternalError> {
        self.resource_repository.new_resource_id().await
    }

    async fn find_resource_id_by_name(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        name: &ResourceName,
    ) -> Result<Option<ResourceID>, InternalError> {
        self.resource_repository
            .find_resource_id_by_name(account_id, schema, name)
            .await
    }

    async fn find_resource_handles_by_ids(
        &self,
        account_id: Option<&odf::AccountID>,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceHandleRow>, InternalError> {
        self.resource_repository
            .find_resource_handles_by_ids(account_id, ids)
            .await
    }

    async fn touch_live_resources(
        &self,
        account_id: &odf::AccountID,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceID>, InternalError> {
        self.resource_repository
            .touch_live_resources(account_id, ids)
            .await
    }

    async fn resolve_resource_ids_by_names(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        names: &[ResourceName],
        visibility: ResourceVisibility,
    ) -> Result<Vec<(ResourceName, ResourceID)>, InternalError> {
        self.resource_repository
            .resolve_resource_ids_by_names(account_id, schema, names, visibility)
            .await
    }

    async fn search_resource_handles(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
        pagination: PaginationOpts,
    ) -> Result<Vec<ResourceHandleRow>, InternalError> {
        self.resource_repository
            .search_resource_handles(account_id, scope, visibility, filter, pagination)
            .await
    }

    async fn count_search_resource_handles(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
    ) -> Result<usize, InternalError> {
        self.resource_repository
            .count_search_resource_handles(account_id, scope, visibility, filter)
            .await
    }

    async fn find_owned_snapshot(
        &self,
        account_id: &odf::AccountID,
        schema: &'static TypeUri,
        id: ResourceID,
    ) -> Result<Option<ResourceSnapshot>, FindOwnedResourceError> {
        let query = ResourceRawEventQuery {
            schema: schema.clone(),
            id,
        };

        let Some(resource_snapshot) = self
            .resource_repository
            .find_resource_snapshot(&query)
            .await?
            .filter(|snapshot| !snapshot.headers.is_deleted())
        else {
            return Ok(None);
        };

        if resource_snapshot.headers.account.did != *account_id {
            return Err(odf::AccessError::Unauthorized(
                ResourceNotOwnedByAccountError {
                    id: resource_snapshot.id,
                    resource_type: schema,
                }
                .into(),
            )
            .into());
        }

        if resource_snapshot.schema != *schema {
            return Err(ResourceTypeMismatchError {
                id: resource_snapshot.id,
                expected_schema: schema.clone(),
                actual_schema: resource_snapshot.schema,
            }
            .into());
        }

        Ok(Some(resource_snapshot))
    }

    async fn find_owned_snapshots(
        &self,
        account_id: &odf::AccountID,
        schema: &'static TypeUri,
        ids: &[ResourceID],
    ) -> Result<FindOwnedSnapshotsOutcome, InternalError> {
        let owned_any_kind: HashMap<ResourceID, ResourceSnapshot> = self
            .resource_repository
            .find_resource_snapshots_by_ids(account_id, ids)
            .await?
            .into_iter()
            .filter(|snapshot| !snapshot.headers.is_deleted())
            .map(|snapshot| (snapshot.id, snapshot))
            .collect();

        let schema_mismatch: Vec<(ResourceID, TypeUri)> = owned_any_kind
            .values()
            .filter(|snapshot| snapshot.schema != *schema)
            .map(|snapshot| (snapshot.id, snapshot.schema.clone()))
            .collect();

        let missing_ids: Vec<ResourceID> = ids
            .iter()
            .copied()
            .filter(|id| !owned_any_kind.contains_key(id))
            .collect();

        let access_denied_ids: HashSet<ResourceID> = self
            .resource_repository
            .find_resource_snapshots_by_schema_and_ids(schema, &missing_ids)
            .await?
            .into_iter()
            .filter(|snapshot| !snapshot.headers.is_deleted())
            .map(|snapshot| snapshot.id)
            .collect();

        let access_denied: Vec<ResourceID> = access_denied_ids.iter().copied().collect();

        let not_found: Vec<ResourceID> = missing_ids
            .into_iter()
            .filter(|id| !access_denied_ids.contains(id))
            .collect();

        let found: Vec<ResourceSnapshot> = owned_any_kind
            .into_values()
            .filter(|snapshot| snapshot.schema == *schema)
            .collect();

        Ok(FindOwnedSnapshotsOutcome {
            found,
            not_found,
            schema_mismatch,
            access_denied,
        })
    }

    async fn get_snapshot_by_id(
        &self,
        id: &ResourceID,
    ) -> Result<Option<ResourceSnapshot>, InternalError> {
        self.resource_repository
            .find_resource_snapshot_by_id(id)
            .await
    }

    async fn find_snapshots_by_ids(
        &self,
        account_id: &odf::AccountID,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceSnapshot>, InternalError> {
        self.resource_repository
            .find_resource_snapshots_by_ids(account_id, ids)
            .await
    }

    async fn list_snapshots(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
        pagination: PaginationOpts,
    ) -> Result<Vec<ResourceSnapshot>, InternalError> {
        let mut resource_snapshots_stream = self
            .resource_repository
            .list_resource_snapshots(account_id, scope, visibility, filter, pagination);

        use tokio_stream::StreamExt;

        let mut resource_snapshots = Vec::new();
        while let Some(resource_snapshot) = resource_snapshots_stream.next().await {
            resource_snapshots.push(resource_snapshot?);
        }

        Ok(resource_snapshots)
    }

    async fn summarize_resources(
        &self,
        account_id: odf::AccountID,
    ) -> Result<Vec<ResourceSummaryRow>, InternalError> {
        self.resource_repository
            .summarize_resources(account_id)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
