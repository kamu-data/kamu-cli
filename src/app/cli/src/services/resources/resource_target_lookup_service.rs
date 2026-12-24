// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu::ReadableDatasetsLookup;
use kamu_resources_facade::{ListResourcesError, ResourceSearchTargets};

use crate::resource_context::ResolvedResourceContext;
use crate::resources::ResourceFacadeFactory;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Looks up the datasets a search of resources is narrowed to.
///
/// The result says what the principal may read at the moment, so it is good for
/// the current transaction only.
#[dill::component(pub)]
pub struct ResourceTargetLookupService {
    readable_datasets_lookup: Arc<ReadableDatasetsLookup>,
    resource_facade_factory: Arc<dyn ResourceFacadeFactory>,
}

impl ResourceTargetLookupService {
    /// Fails if a dataset given by alias is missing or not readable
    pub async fn find_targets(
        &self,
        resolved_context: &ResolvedResourceContext,
        patterns: &[odf::DatasetRefPattern],
    ) -> Result<ResourceSearchTargets, ListResourcesError> {
        match resolved_context {
            ResolvedResourceContext::LocalWorkspace => {
                let datasets = self.readable_datasets_lookup.find(patterns).await?;
                datasets.unreadable.ensure_found()?;
                Ok(ResourceSearchTargets {
                    readable: datasets.handles.into_iter().map(Into::into).collect(),
                    unreadable_ids: datasets.unreadable.ids,
                })
            }
            ResolvedResourceContext::RemoteWorkspace { backend_url, .. } => {
                self.resource_facade_factory
                    .get_remote_resource_facade(backend_url)
                    .find_search_targets(patterns)
                    .await
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
