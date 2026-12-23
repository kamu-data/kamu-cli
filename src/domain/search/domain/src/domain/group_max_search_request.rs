// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Groups the matching documents by a keyword field and returns the maximum of
/// another field within each group, as stored in the document that holds it.
///
/// Documents are compared at the index precision of `max_of` (milliseconds for
/// dates); among documents tied at that precision, the one with the highest
/// `tie_breaker` wins, or any one if there is none.
#[derive(Debug)]
pub struct GroupMaxSearchRequest {
    /// Allowed entity types (empty means all)
    pub entity_schemas: Vec<SearchEntitySchemaName>,

    /// Structured filter
    pub filter: Option<SearchFilterExpr>,

    /// Keyword field to group by
    pub group_by: SearchFieldPath,

    /// Date or numeric field to take the maximum of
    pub max_of: SearchFieldPath,

    /// Sortable field whose highest value wins among documents tied on `max_of`
    pub tie_breaker: Option<SearchFieldPath>,

    /// Maximum number of groups to return
    pub max_groups: usize,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Default)]
pub struct GroupMaxSearchResponse {
    pub groups: Vec<GroupMaxSearchGroup>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct GroupMaxSearchGroup {
    /// Value of the `group_by` field
    pub key: String,

    /// Maximum of the `max_of` field, as stored in the source document; null
    /// if that document lacks the field
    pub max_value: serde_json::Value,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
