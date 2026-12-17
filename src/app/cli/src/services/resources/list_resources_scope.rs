// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{ResourceQuery, ResourceTypeDescriptor, ResourceVisibility};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What `kamu list` was asked to show.
///
/// Column shape follows the *arity* of the request, not its results: one type
/// keeps that type's own columns, more than one falls back to generic columns
/// plus `Type`. Letting the results decide would make the output schema depend
/// on the data, so the same command could emit different columns on different
/// days.
#[derive(Debug, Clone)]
pub enum ListResourcesScope {
    /// One type, optionally narrowed by a name pattern or exact ID.
    ByType(ResourceTypeDescriptor, Option<ResourceQuery>),
    /// Two or more named types, each with its own query.
    Types(Vec<(ResourceTypeDescriptor, Option<ResourceQuery>)>),
    /// Every type, optionally narrowed by one query applying to all.
    All(Option<ResourceQuery>),
}

impl ListResourcesScope {
    /// Whether the generic column set applies (`Type` column, no per-type
    /// columns).
    pub(crate) fn is_generic(&self) -> bool {
        match self {
            Self::ByType(..) => false,
            Self::Types(_) | Self::All(_) => true,
        }
    }

    /// Ids find resources in any state, so a scope of ids alone includes
    /// deleted ones; any other scope follows the requested visibility.
    pub(crate) fn effective_visibility(&self, requested: ResourceVisibility) -> ResourceVisibility {
        let only_ids = match self {
            Self::ByType(_, query) | Self::All(query) => Self::is_id_query(query.as_ref()),
            Self::Types(type_queries) => type_queries
                .iter()
                .all(|(_, query)| Self::is_id_query(query.as_ref())),
        };

        if only_ids {
            requested.of_ids()
        } else {
            requested
        }
    }

    fn is_id_query(query: Option<&ResourceQuery>) -> bool {
        match query {
            Some(ResourceQuery::ExactIds(_)) => true,
            Some(ResourceQuery::ExactNames(_) | ResourceQuery::NamePattern(_)) | None => false,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
