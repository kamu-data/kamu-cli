// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::{TryStreamExt, stream};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_core::TenancyConfig;
use kamu_datasets::{
    DatasetPermission,
    DatasetPermissionChecker,
    DatasetPermissionCheckerExt,
    DatasetRegistry,
    DatasetRegistryExt,
};

use crate::utils::datasets_filtering::filter_dataset_handle_stream;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Finds the datasets the principal may read by references and patterns. A bare
/// name or pattern covers the principal's own account only. A dataset the
/// principal may not read is reported as a missing one is.
#[dill::component(pub)]
pub struct ReadableDatasetsLookup {
    dataset_registry: Arc<dyn DatasetRegistry>,
    dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
    principal: Arc<Principal>,
    tenancy_config: TenancyConfig,
}

impl ReadableDatasetsLookup {
    pub async fn find(
        &self,
        dataset_ref_patterns: &[odf::DatasetRefPattern],
    ) -> Result<ReadableDatasets, InternalError> {
        let readable_by_id = self.find_by_ids(dataset_ref_patterns).await?;
        let mut found = ReadableDatasets::default();

        for dataset_ref_pattern in dataset_ref_patterns {
            let readable = match Self::id_of(dataset_ref_pattern) {
                Some(dataset_id) => readable_by_id
                    .get(dataset_id)
                    .cloned()
                    .into_iter()
                    .collect(),
                None => self.find_by_pattern(dataset_ref_pattern).await?,
            };
            if readable.is_empty() {
                found.unreadable.note(dataset_ref_pattern);
            }
            found.handles.extend(readable);
        }

        let mut ids = HashSet::new();
        found.handles.retain(|handle| ids.insert(handle.id.clone()));
        Ok(found)
    }

    /// Looks up the datasets given by ID in one batch, as there may be many.
    /// Leaves out what is missing or not readable
    async fn find_by_ids(
        &self,
        dataset_ref_patterns: &[odf::DatasetRefPattern],
    ) -> Result<HashMap<odf::DatasetID, odf::DatasetHandle>, InternalError> {
        let dataset_ids = dataset_ref_patterns
            .iter()
            .filter_map(Self::id_of)
            .map(Cow::Borrowed)
            .collect::<HashSet<_>>();
        let resolution = self
            .dataset_registry
            .resolve_multiple_dataset_handles_by_ids(&dataset_ids.into_iter().collect::<Vec<_>>())
            .await
            .int_err()?;
        for (_, error) in resolution.unresolved_datasets {
            match error {
                odf::DatasetRefUnresolvedError::NotFound(_) => {}
                odf::DatasetRefUnresolvedError::Internal(error) => return Err(error),
            }
        }

        let candidates = resolution.resolved_handles.into_iter().map(Ok);
        self.dataset_permission_checker
            .filtered_datasets_stream(
                &self.principal,
                Box::pin(stream::iter(candidates)),
                DatasetPermission::Read,
            )
            .map_ok(|handle| (handle.id.clone(), handle))
            .try_collect()
            .await
    }

    fn id_of(dataset_ref_pattern: &odf::DatasetRefPattern) -> Option<&odf::DatasetID> {
        match dataset_ref_pattern {
            odf::DatasetRefPattern::Ref(dataset_ref) => dataset_ref.id(),
            odf::DatasetRefPattern::Pattern(_) => None,
        }
    }

    /// Returns nothing for a dataset that is missing or not readable
    pub async fn find_by_pattern(
        &self,
        dataset_ref_pattern: &odf::DatasetRefPattern,
    ) -> Result<Vec<odf::DatasetHandle>, InternalError> {
        let candidates: odf::dataset::DatasetHandleStream<'_> = match dataset_ref_pattern {
            odf::DatasetRefPattern::Ref(dataset_ref) => {
                let maybe_handle = self
                    .dataset_registry
                    .try_resolve_dataset_handle_by_ref(dataset_ref)
                    .await?;
                Box::pin(stream::iter(maybe_handle.map(Ok)))
            }
            odf::DatasetRefPattern::Pattern(pattern) => {
                let Some(account_name) = pattern
                    .account_name
                    .as_ref()
                    .or_else(|| self.tenancy_config.bare_alias_account_name(&self.principal))
                else {
                    return Ok(Vec::new());
                };
                filter_dataset_handle_stream(
                    self.dataset_registry
                        .all_dataset_handles_by_owner_name(account_name),
                    |handle| {
                        pattern
                            .dataset_name_pattern
                            .matches(&handle.alias.dataset_name)
                    },
                )
            }
        };

        self.dataset_permission_checker
            .filtered_datasets_stream(&self.principal, candidates, DatasetPermission::Read)
            .try_collect()
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Default)]
pub struct ReadableDatasets {
    /// Each dataset once, however many references and patterns match it
    pub handles: Vec<odf::DatasetHandle>,
    pub unreadable: UnreadableDatasets,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// References to single datasets that the principal may not read: each may be
/// gone, hidden from the principal, or never have existed
#[derive(Debug, Default)]
pub struct UnreadableDatasets {
    /// Given by ID
    pub ids: Vec<odf::DatasetID>,
    /// Given by alias
    pub missing: Vec<odf::DatasetRef>,
}

impl UnreadableDatasets {
    /// Notes a reference or pattern that gave no dataset. A pattern may match
    /// nothing, so it is not noted
    pub fn note(&mut self, dataset_ref_pattern: &odf::DatasetRefPattern) {
        if let odf::DatasetRefPattern::Ref(dataset_ref) = dataset_ref_pattern {
            match dataset_ref.id() {
                Some(id) => self.ids.push(id.clone()),
                None => self.missing.push(dataset_ref.clone()),
            }
        }
    }

    /// Fails if a dataset given by alias was not found
    pub fn ensure_found(&self) -> Result<(), odf::DatasetNotFoundError> {
        match self.missing.first() {
            Some(dataset_ref) => Err(odf::DatasetNotFoundError {
                dataset_ref: dataset_ref.clone(),
            }),
            None => Ok(()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
