// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, serde::Deserialize)]
pub struct SearchResponse {
    pub took: u64,
    pub timed_out: bool,
    pub hits: SearchHitsResponse,
    pub aggregations: Option<serde_json::Value>,
}

#[derive(Debug, serde::Deserialize)]
pub struct SearchHitsResponse {
    pub total: Option<SearchHitsTotalResponse>,
    pub hits: Vec<SearchHitResponse>,
}

#[derive(Debug, serde::Deserialize)]
pub struct SearchHitsTotalResponse {
    pub value: u64,
    pub relation: SearchHitsTotalRelation,
}

#[derive(Debug, serde::Deserialize)]
pub enum SearchHitsTotalRelation {
    #[serde(rename = "eq")]
    Eq,
    #[serde(rename = "gte")]
    Gte,
}

#[derive(Debug, serde::Deserialize)]
pub struct SearchHitResponse {
    #[serde(rename = "_index")]
    pub index: String,

    #[serde(rename = "_id")]
    pub id: Option<String>,

    #[serde(rename = "_score")]
    pub score: Option<f64>,

    #[serde(rename = "_source")]
    pub source: Option<serde_json::Value>,

    pub highlight: Option<serde_json::Value>,

    #[serde(rename = "_explanation")]
    pub explanation: Option<serde_json::Value>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Aggregations of a query built by `ElasticsearchQueryBuilder::build_group_max_query`
#[derive(Debug, serde::Deserialize)]
pub struct GroupMaxAggregationsResponse {
    pub groups: GroupMaxGroupsResponse,
}

#[derive(Debug, serde::Deserialize)]
pub struct GroupMaxGroupsResponse {
    pub buckets: Vec<GroupMaxBucketResponse>,
}

#[derive(Debug, serde::Deserialize)]
pub struct GroupMaxBucketResponse {
    pub key: String,
    pub max_value: GroupMaxTopHitsResponse,
}

#[derive(Debug, serde::Deserialize)]
pub struct GroupMaxTopHitsResponse {
    pub hits: SearchHitsResponse,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
