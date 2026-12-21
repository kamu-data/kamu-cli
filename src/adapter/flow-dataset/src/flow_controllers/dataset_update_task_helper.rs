// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use kamu_core::{DatasetUpdateKind, DatasetUpdateKindResolver, ResolveDatasetUpdateKindError};
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;

use crate::DatasetTaskHelper;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the controllers share whose `Task` resources update a dataset
pub(crate) struct DatasetUpdateTaskHelper {
    dataset_task_helper: DatasetTaskHelper,
    dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
}

impl DatasetUpdateTaskHelper {
    pub(crate) fn new(
        dataset_entry_service: Arc<dyn DatasetEntryService>,
        dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
    ) -> Self {
        Self {
            dataset_task_helper: DatasetTaskHelper::new(dataset_entry_service),
            dataset_update_kind_resolver,
        }
    }

    /// The dataset of the flow and how it is updated. `None` for a deleted
    /// dataset and for an ambiguous pull alias: the legacy task system fails
    /// such a task with its reason
    pub(crate) async fn resolve_target(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<(odf::metadata::datasets::DatasetHandle, DatasetUpdateKind)>, InternalError>
    {
        let Some(target) = self.dataset_task_helper.resolve_target(flow).await? else {
            return Ok(None);
        };

        match self
            .dataset_update_kind_resolver
            .resolve_update_kind(&target.clone().into())
            .await
        {
            Ok(kind) => Ok(Some((target, kind))),
            Err(ResolveDatasetUpdateKindError::AmbiguousSource(_)) => Ok(None),
            Err(ResolveDatasetUpdateKindError::Internal(e)) => Err(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
