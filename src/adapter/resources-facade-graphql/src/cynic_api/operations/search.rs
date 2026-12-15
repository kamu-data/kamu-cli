// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use cynic::QueryBuilder;
use internal_error::InternalError;
use kamu_resources_facade::SearchResourcesRequest;

use crate::cynic_api::fragments::{
    ResourceAccountResolutionProblem,
    ResourceHandleConnection,
    ResourceInvalidLabelFilterProblem,
    ResourceOwnerLookupProblem,
    ResourceTargetLookupProblem,
    ResourceUnsupportedSelectorProblem,
};
use crate::cynic_api::inputs::SearchResourcesInput;
use crate::cynic_api::schema;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Query", variables = "SearchHandlesVariables")]
pub(crate) struct SearchHandlesQuery {
    pub resources: SearchHandlesResources,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Resources", variables = "SearchHandlesVariables")]
pub(crate) struct SearchHandlesResources {
    #[arguments(query: $query, page: $page, perPage: $per_page)]
    pub handles_by_selectors: ResourceHandleListOutcome,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::InlineFragments, Debug, Clone)]
#[cynic(variables = "SearchHandlesVariables")]
pub(crate) enum ResourceHandleListOutcome {
    ResourceHandleConnection(ResourceHandleConnection),
    ResourceUnsupportedSelectorProblem(ResourceUnsupportedSelectorProblem),
    ResourceAccountResolutionProblem(ResourceAccountResolutionProblem),
    ResourceInvalidLabelFilterProblem(ResourceInvalidLabelFilterProblem),
    ResourceOwnerLookupProblem(ResourceOwnerLookupProblem),
    ResourceTargetLookupProblem(ResourceTargetLookupProblem),
    #[cynic(fallback)]
    Unknown,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryVariables, Debug, Clone)]
pub(crate) struct SearchHandlesVariables {
    pub query: SearchResourcesInput,
    pub page: i32,
    pub per_page: i32,
    pub with_total_count: bool,
}

impl SearchHandlesVariables {
    pub(crate) fn new(request: &SearchResourcesRequest) -> Result<Self, InternalError> {
        let (page, per_page) = request.pagination.as_page_params(Self::DEFAULT_PAGE_SIZE)?;
        Ok(Self {
            query: request.try_into()?,
            page,
            per_page,
            with_total_count: request.with_total_count,
        })
    }

    const DEFAULT_PAGE_SIZE: usize = 100;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn build_operation(
    variables: SearchHandlesVariables,
) -> cynic::Operation<SearchHandlesQuery, SearchHandlesVariables> {
    SearchHandlesQuery::build(variables)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
