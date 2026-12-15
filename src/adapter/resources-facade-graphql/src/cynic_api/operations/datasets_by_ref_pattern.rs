// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use cynic::QueryBuilder;

use crate::cynic_api::scalars::DatasetRefPattern;
use crate::cynic_api::schema;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Query", variables = "DatasetsByRefPatternVariables")]
pub(crate) struct DatasetsByRefPatternQuery {
    pub datasets: DatasetsByRefPatternRoot,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Datasets", variables = "DatasetsByRefPatternVariables")]
pub(crate) struct DatasetsByRefPatternRoot {
    #[arguments(datasetRefPattern: $pattern)]
    pub by_ref_pattern: Vec<Dataset>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
pub(crate) struct Dataset {
    pub id: odf::DatasetID,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryVariables, Debug, Clone)]
pub(crate) struct DatasetsByRefPatternVariables {
    pub pattern: DatasetRefPattern,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn build_operation(
    variables: DatasetsByRefPatternVariables,
) -> cynic::Operation<DatasetsByRefPatternQuery, DatasetsByRefPatternVariables> {
    DatasetsByRefPatternQuery::build(variables)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
