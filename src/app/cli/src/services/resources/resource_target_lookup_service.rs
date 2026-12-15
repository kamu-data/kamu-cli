// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu::domain::TenancyConfig;
use kamu::utils::datasets_filtering::find_readable_datasets_by_pattern;
use kamu_accounts::Principal;
use kamu_datasets::{DatasetPermissionChecker, DatasetRegistry};
use kamu_resources_facade::ListResourcesError;

use crate::resource_context::ResolvedResourceContext;
use crate::resources::{CurrentTargets, ReadableTargets, ResourceFacadeFactory};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Looks up the datasets a search of resources is narrowed to.
///
/// The result says what the principal may read at the moment, so it is good for
/// the current transaction only.
#[dill::component(pub)]
pub struct ResourceTargetLookupService {
    tenancy_config: TenancyConfig,
    dataset_registry: Arc<dyn DatasetRegistry>,
    dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
    principal: Arc<Principal>,
    resource_facade_factory: Arc<dyn ResourceFacadeFactory>,
}

impl ResourceTargetLookupService {
    /// Takes the datasets that can be read, and notes the others. `None` if there
    /// are no patterns
    pub async fn find_current_targets(
        &self,
        resolved_context: &ResolvedResourceContext,
        patterns: &[odf::DatasetRefPattern],
    ) -> Result<Option<CurrentTargets>, ListResourcesError> {
        if patterns.is_empty() {
            return Ok(None);
        }

        let mut unresolved = Vec::new();
        let mut note_unresolved = |pattern: &odf::DatasetRefPattern| {
            if let odf::DatasetRefPattern::Ref(dataset_ref) = pattern {
                unresolved.push(dataset_ref.clone());
            }
        };

        let readable = match resolved_context {
            ResolvedResourceContext::LocalWorkspace => {
                let mut readable = Vec::new();
                for pattern in patterns {
                    let handles = find_readable_datasets_by_pattern(
                        self.dataset_registry.as_ref(),
                        self.dataset_permission_checker.as_ref(),
                        &self.principal,
                        self.tenancy_config,
                        pattern,
                    )
                    .await?;
                    if handles.is_empty() {
                        note_unresolved(pattern);
                    }
                    readable.extend(handles);
                }
                ReadableTargets::Local(readable)
            }
            ResolvedResourceContext::RemoteWorkspace { backend_url, .. } => {
                let resource_facade = self
                    .resource_facade_factory
                    .get_remote_resource_facade(backend_url);
                let mut readable = Vec::new();
                for pattern in patterns {
                    let ids = resource_facade.find_target_datasets(pattern).await?;
                    if ids.is_empty() {
                        note_unresolved(pattern);
                    }
                    readable.extend(ids);
                }
                ReadableTargets::Remote(readable)
            }
        };

        Ok(Some(CurrentTargets::new(readable, unresolved)))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
