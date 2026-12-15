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
    ResourceConnection,
    ResourceInvalidLabelFilterProblem,
    ResourceOwnerLookupProblem,
    ResourceTargetLookupProblem,
    ResourceUnsupportedSelectorProblem,
};
use crate::cynic_api::inputs::SearchResourcesInput;
use crate::cynic_api::schema;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Query", variables = "SearchVariables")]
pub(crate) struct SearchQuery {
    pub resources: SearchResources,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Resources", variables = "SearchVariables")]
pub(crate) struct SearchResources {
    #[arguments(query: $query, page: $page, perPage: $per_page)]
    pub by_selectors: ResourceListOutcome,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::InlineFragments, Debug, Clone)]
#[cynic(variables = "SearchVariables")]
pub(crate) enum ResourceListOutcome {
    ResourceConnection(ResourceConnection),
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
pub(crate) struct SearchVariables {
    pub query: SearchResourcesInput,
    pub page: i32,
    pub per_page: i32,
    pub with_total_count: bool,
}

impl SearchVariables {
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
    variables: SearchVariables,
) -> cynic::Operation<SearchQuery, SearchVariables> {
    SearchQuery::build(variables)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
