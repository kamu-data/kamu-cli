// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use cynic::QueryBuilder;

use crate::cynic_api::schema;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Query")]
pub(crate) struct SupportedResourceTypesQuery {
    pub resources: SupportedResourceTypesRoot,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Resources")]
pub(crate) struct SupportedResourceTypesRoot {
    pub supported_resource_types: Vec<ResourceTypeDescriptor>,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
pub(crate) struct ResourceTypeDescriptor {
    pub canonical_selector: kamu_resources::ResourceSelectorName,
    pub selector_aliases: Vec<kamu_resources::ResourceSelectorName>,
    pub schema: kamu_resources::TypeUri,
    pub list_columns: Vec<ResourceListColumnDescriptor>,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
pub(crate) struct ResourceListColumnDescriptor {
    pub key: String,
    pub header: String,
    pub data_type: ResourceListColumnDataType,
    pub visibility: ResourceListColumnVisibility,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::Enum, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResourceListColumnDataType {
    String,
    #[cynic(rename = "U_INT_64")]
    UInt64,
    Bool,
    DateTime,
}

impl From<ResourceListColumnDataType> for kamu_resources::ResourceListColumnDataType {
    fn from(value: ResourceListColumnDataType) -> Self {
        match value {
            ResourceListColumnDataType::String => Self::String,
            ResourceListColumnDataType::UInt64 => Self::UInt64,
            ResourceListColumnDataType::Bool => Self::Bool,
            ResourceListColumnDataType::DateTime => Self::DateTime,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(cynic::Enum, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResourceListColumnVisibility {
    Default,
    WideOnly,
}

impl From<ResourceListColumnVisibility> for kamu_resources::ResourceListColumnVisibility {
    fn from(value: ResourceListColumnVisibility) -> Self {
        match value {
            ResourceListColumnVisibility::Default => Self::Default,
            ResourceListColumnVisibility::WideOnly => Self::WideOnly,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn build_operation() -> cynic::Operation<SupportedResourceTypesQuery, ()> {
    SupportedResourceTypesQuery::build(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
