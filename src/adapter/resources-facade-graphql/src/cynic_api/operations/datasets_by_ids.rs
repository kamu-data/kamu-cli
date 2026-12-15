// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use cynic::QueryBuilder;

use crate::cynic_api::fragments::Dataset;
use crate::cynic_api::schema;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Query", variables = "DatasetsByIdsVariables")]
pub(crate) struct DatasetsByIdsQuery {
    pub datasets: DatasetsByIdsRoot,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Datasets", variables = "DatasetsByIdsVariables")]
pub(crate) struct DatasetsByIdsRoot {
    #[arguments(datasetIds: $ids, skipMissing: true)]
    pub by_ids: Vec<Dataset>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryVariables, Debug, Clone)]
pub(crate) struct DatasetsByIdsVariables {
    pub ids: Vec<odf::DatasetID>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn build_operation(
    variables: DatasetsByIdsVariables,
) -> cynic::Operation<DatasetsByIdsQuery, DatasetsByIdsVariables> {
    DatasetsByIdsQuery::build(variables)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
