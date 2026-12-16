// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::sync::Arc;

use dill::{component, interface};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_datasets::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn GetDatasetDownstreamDependenciesUseCase)]
pub struct GetDatasetDownstreamDependenciesUseCaseImpl {
    dependency_graph_service: Arc<dyn DependencyGraphService>,
    dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
    dataset_entry_service: Arc<dyn DatasetEntryService>,
    principal: Arc<Principal>,
}

#[async_trait::async_trait]
impl GetDatasetDownstreamDependenciesUseCase for GetDatasetDownstreamDependenciesUseCaseImpl {
    #[tracing::instrument(
        level = "info",
        name = "GetDatasetDownstreamDependenciesUseCase::execute",
        skip_all,
        fields(dataset_id)
    )]
    async fn execute(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<Vec<DatasetDependency>, GetDatasetDownstreamDependenciesError> {
        use tokio_stream::StreamExt;

        // TODO: PERF: chunk the stream
        let downstream_dependency_ids = self
            .dependency_graph_service
            .get_downstream_dependencies(dataset_id)
            .await
            .collect::<Vec<_>>()
            .await;
        if downstream_dependency_ids.is_empty() {
            return Ok(Vec::new());
        }

        // NOTE: Borrow-checker can't digest the upfront transformation during stream
        //       data collection. So we need to make an additional vector.
        let downstream_dependency_ids = downstream_dependency_ids
            .into_iter()
            .map(Cow::Owned)
            .collect::<Vec<_>>();
        // Cut off datasets that we don't have access to
        let authorized_ids = self
            .dataset_permission_checker
            .classify_dataset_ids_by_allowance(
                &self.principal,
                &downstream_dependency_ids,
                DatasetPermission::Read,
            )
            .await?
            .authorized_ids
            .into_iter()
            .map(Cow::Owned)
            .collect::<Vec<_>>();

        let dataset_entries_resolution = self
            .dataset_entry_service
            .get_multiple_entries(&authorized_ids)
            .await
            .int_err()?;

        Ok(dataset_entries_resolution
            .resolved_entries
            .into_iter()
            .map(|e| DatasetDependency::Resolved(e.handle))
            .collect())
    }

    #[tracing::instrument(
        level = "info",
        name = "GetDatasetDownstreamDependenciesUseCase::count",
        skip_all,
        fields(%dataset_id)
    )]
    async fn count(&self, dataset_id: &odf::DatasetID) -> Result<usize, InternalError> {
        use tokio_stream::StreamExt;

        // Downstreams the caller cannot read are counted for maintainers only:
        // to anyone else, the count would reveal that such datasets exist
        if self
            .dataset_permission_checker
            .is_permission_granted(&self.principal, dataset_id, DatasetPermission::Maintain)
            .await?
        {
            return Ok(self
                .dependency_graph_service
                .get_downstream_dependencies_count(dataset_id)
                .await);
        }

        let downstream_dependency_ids = self
            .dependency_graph_service
            .get_downstream_dependencies(dataset_id)
            .await
            .collect::<Vec<_>>()
            .await;
        if downstream_dependency_ids.is_empty() {
            return Ok(0);
        }

        let downstream_dependency_ids = downstream_dependency_ids
            .into_iter()
            .map(Cow::Owned)
            .collect::<Vec<_>>();

        let readable_count = self
            .dataset_permission_checker
            .classify_dataset_ids_by_allowance(
                &self.principal,
                &downstream_dependency_ids,
                DatasetPermission::Read,
            )
            .await?
            .authorized_ids
            .len();

        Ok(readable_count)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
