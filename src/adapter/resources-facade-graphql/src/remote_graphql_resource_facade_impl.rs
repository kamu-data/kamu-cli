// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;

use graphql_http::{GraphqlHttpClient, GraphqlHttpRequestError};
use kamu_resources as domain;
use kamu_resources::{ResourceRef, ResourceVisibility};
use kamu_resources_facade::{
    ApplyManifestBatchRequest,
    ApplyManifestBatchResponse,
    ApplyManifestError,
    ApplyManifestRequest,
    BatchResourceError,
    BatchResourceResponse,
    ListResourcesError,
    ListSupportedResourceTypesError,
    RenderResourceManifestResult,
    ResourceDeletion,
    ResourceFacade,
    ResourceLookupProblem,
    ResourceManifestFormat,
    ResourceSearchTarget,
    ResourceSearchTargets,
    ResourcesSummaryError,
    ResourcesSummaryRequest,
    SearchResourceHandlesResponse,
    SearchResourcesRequest,
    SearchResourcesResponse,
    SpecViewOpts,
    validate_search_request,
};
use url::Url;

use crate::{cynic_api, outcome_mapper};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Note: intentionally not a dill component, used via factories
pub struct RemoteGraphqlResourceFacadeImpl {
    graphql_client: GraphqlHttpClient,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl RemoteGraphqlResourceFacadeImpl {
    pub fn new(backend_url: &Url, maybe_access_token: Option<String>) -> Self {
        Self {
            graphql_client: GraphqlHttpClient::from_backend_url(backend_url, maybe_access_token),
        }
    }

    /// Looks up the datasets to search by on the node. Fails if one given by
    /// alias is missing or not readable. A local facade has no such method, as
    /// its callers look the datasets up themselves
    pub async fn find_search_targets(
        &self,
        patterns: &[odf::DatasetRefPattern],
    ) -> Result<ResourceSearchTargets, ListResourcesError> {
        let mut ids = Vec::new();
        let mut names_and_patterns = Vec::new();
        for pattern in patterns {
            match pattern.as_dataset_ref().and_then(odf::DatasetRef::id) {
                Some(id) => ids.push(id.clone()),
                None => names_and_patterns.push(pattern),
            }
        }

        // At once, as a watch looks its datasets up by ID for each reading
        let mut readable = if ids.is_empty() {
            Vec::new()
        } else {
            self.find_datasets_by_ids(ids.clone()).await?
        };
        ids.retain(|id| readable.iter().all(|target| target.dataset_id != *id));

        for pattern in names_and_patterns {
            let targets = self.find_datasets_by_pattern(pattern).await?;
            if targets.is_empty()
                && let Some(dataset_ref) = pattern.as_dataset_ref()
            {
                return Err(odf::DatasetNotFoundError {
                    dataset_ref: dataset_ref.clone(),
                }
                .into());
            }
            readable.extend(targets);
        }

        let mut seen_ids = HashSet::new();
        readable.retain(|target| seen_ids.insert(target.dataset_id.clone()));
        Ok(ResourceSearchTargets {
            readable,
            unreadable_ids: ids,
        })
    }

    async fn find_datasets_by_ids(
        &self,
        ids: Vec<odf::DatasetID>,
    ) -> Result<Vec<ResourceSearchTarget>, GraphqlHttpRequestError> {
        use cynic_api::operations::datasets_by_ids as Operation;

        let response: Operation::DatasetsByIdsQuery = self
            .graphql_client
            .execute_operation(Operation::build_operation(
                Operation::DatasetsByIdsVariables { ids },
            ))
            .await?;

        Ok(response
            .datasets
            .by_ids
            .into_iter()
            .map(Into::into)
            .collect())
    }

    async fn find_datasets_by_pattern(
        &self,
        pattern: &odf::DatasetRefPattern,
    ) -> Result<Vec<ResourceSearchTarget>, GraphqlHttpRequestError> {
        use cynic_api::operations::datasets_by_ref_pattern as Operation;

        let variables = Operation::DatasetsByRefPatternVariables {
            pattern: pattern.into(),
        };

        let response: Operation::DatasetsByRefPatternQuery = self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await?;

        Ok(response
            .datasets
            .by_ref_pattern
            .into_iter()
            .map(Into::into)
            .collect())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceFacade for RemoteGraphqlResourceFacadeImpl {
    async fn list_supported_resource_types(
        &self,
    ) -> Result<Vec<domain::ResourceTypeDescriptor>, ListSupportedResourceTypesError> {
        use cynic_api::operations::supported_resource_types as Operation;

        let response: Operation::SupportedResourceTypesQuery = self
            .graphql_client
            .execute_operation(Operation::build_operation())
            .await?;

        Ok(response
            .resources
            .supported_resource_types
            .into_iter()
            .map(Into::into)
            .collect())
    }

    async fn summary(
        &self,
        request: ResourcesSummaryRequest,
    ) -> Result<domain::ResourcesSummary, ResourcesSummaryError> {
        use cynic_api::operations::summary as Operation;

        let variables = Operation::SummaryVariables::new(&request);

        let response: Operation::SummaryQuery = self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await?;

        outcome_mapper::map_summary_outcome(response.resources.summary)
    }

    async fn get(
        &self,
        resource_refs: Vec<ResourceRef>,
        spec_view: SpecViewOpts,
        visibility: ResourceVisibility,
    ) -> Result<BatchResourceResponse<domain::Resource, ResourceLookupProblem>, BatchResourceError>
    {
        use cynic_api::operations::get as Operation;

        let variables =
            Operation::ResourceRefsVariables::new(&resource_refs, spec_view, visibility);

        let response: Operation::GetResourcesQuery = self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await?;

        outcome_mapper::map_batch_get_resources_outcome(
            response.resources.by_refs,
            &resource_refs,
            visibility,
        )
    }

    async fn get_handles(
        &self,
        resource_refs: Vec<ResourceRef>,
        visibility: ResourceVisibility,
    ) -> Result<
        BatchResourceResponse<domain::ResourceHandle, ResourceLookupProblem>,
        BatchResourceError,
    > {
        use cynic_api::operations::handle as Operation;

        let variables = Operation::ResourceHandleRefsVariables::new(&resource_refs, visibility);

        let response: Operation::GetResourceHandlesQuery = self
            .graphql_client
            .execute_operation(Operation::build_handles_operation(variables))
            .await?;

        outcome_mapper::map_batch_get_handles_outcome(
            response.resources.handles_by_refs,
            &resource_refs,
            visibility,
        )
    }

    async fn render_manifests(
        &self,
        resource_refs: Vec<ResourceRef>,
        format: ResourceManifestFormat,
        spec_view: SpecViewOpts,
        visibility: ResourceVisibility,
    ) -> Result<
        BatchResourceResponse<RenderResourceManifestResult, ResourceLookupProblem>,
        BatchResourceError,
    > {
        use cynic_api::operations::render_manifest as Operation;

        let variables = Operation::RenderResourceManifestsVariables::new(
            &resource_refs,
            format,
            spec_view,
            visibility,
        );

        let response: Operation::RenderManifestsQuery = self
            .graphql_client
            .execute_operation(Operation::build_manifests_operation(variables))
            .await?;

        outcome_mapper::map_batch_render_manifests_outcome(
            response.resources.render_manifests,
            &resource_refs,
            visibility,
        )
    }

    async fn search(
        &self,
        request: SearchResourcesRequest,
    ) -> Result<SearchResourcesResponse, ListResourcesError> {
        use cynic_api::operations::search_summaries as Operation;

        // `did` has no wire representation, so it would be dropped. Rejecting
        // here keeps the remote surface agreeing with the local one. Labels do
        // travel now, per selector.
        validate_search_request(&request)?;

        let variables =
            Operation::SearchVariables::new(&request).map_err(ListResourcesError::Internal)?;

        let response: Operation::SearchQuery = self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await?;

        outcome_mapper::map_search_outcome(response.resources.by_selectors)
    }

    async fn search_handles(
        &self,
        request: SearchResourcesRequest,
    ) -> Result<SearchResourceHandlesResponse, ListResourcesError> {
        use cynic_api::operations::search as SearchOperation;

        validate_search_request(&request)?;

        let variables = SearchOperation::SearchHandlesVariables::new(&request)
            .map_err(ListResourcesError::Internal)?;

        let response: SearchOperation::SearchHandlesQuery = self
            .graphql_client
            .execute_operation(SearchOperation::build_operation(variables))
            .await?;

        outcome_mapper::map_search_handles_outcome(response.resources.handles_by_selectors)
    }

    async fn plan_apply_manifest(
        &self,
        request: ApplyManifestRequest,
    ) -> Result<domain::ApplyManifestPlanningDecision, ApplyManifestError> {
        use cynic_api::operations::apply as Operation;

        let variables = Operation::ApplyManifestVariables::new(request, true);

        let response: Operation::ApplyManifestMutation = self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await?;

        response
            .resources
            .apply_manifest
            .try_into_planning_decision()
    }

    async fn apply_manifest(
        &self,
        request: ApplyManifestRequest,
    ) -> Result<domain::ApplyManifestApplicationDecision, ApplyManifestError> {
        use cynic_api::operations::apply as Operation;

        let variables = Operation::ApplyManifestVariables::new(request, false);

        let response: Operation::ApplyManifestMutation = self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await?;

        response
            .resources
            .apply_manifest
            .try_into_application_decision()
    }

    async fn plan_apply_manifests(
        &self,
        request: ApplyManifestBatchRequest,
    ) -> Result<ApplyManifestBatchResponse<domain::ApplyManifestPlanningDecision>, BatchResourceError>
    {
        use cynic_api::operations::apply_batch as Operation;

        let variables = Operation::ApplyManifestsVariables::new(request, true);

        match self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await
        {
            Ok(response) => outcome_mapper::map_batch_apply_manifests_planning_outcome(
                response.resources.apply_manifests,
            ),
            Err(error) => outcome_mapper::map_batch_apply_manifests_planning_rollback(error),
        }
    }

    async fn apply_manifests(
        &self,
        request: ApplyManifestBatchRequest,
    ) -> Result<
        ApplyManifestBatchResponse<domain::ApplyManifestApplicationDecision>,
        BatchResourceError,
    > {
        use cynic_api::operations::apply_batch as Operation;

        let variables = Operation::ApplyManifestsVariables::new(request, false);

        match self
            .graphql_client
            .execute_operation(Operation::build_operation(variables))
            .await
        {
            Ok(response) => outcome_mapper::map_batch_apply_manifests_application_outcome(
                response.resources.apply_manifests,
            ),
            Err(error) => outcome_mapper::map_batch_apply_manifests_application_rollback(error),
        }
    }

    async fn delete(
        &self,
        resource_refs: Vec<ResourceRef>,
    ) -> Result<BatchResourceResponse<ResourceDeletion, ResourceLookupProblem>, BatchResourceError>
    {
        use cynic_api::operations::delete as Operation;

        let variables = Operation::DeleteVariables {
            resource_refs: cynic_api::inputs::resource_ref_inputs(&resource_refs),
        };

        let response: Operation::DeleteMutation = self
            .graphql_client
            .execute_operation(Operation::build_delete_operation(variables))
            .await?;

        outcome_mapper::map_batch_delete_outcome(response.resources.delete, &resource_refs)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
