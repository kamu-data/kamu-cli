// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::{InternalError, ResultIntoInternal};
use kamu_adapter_task_dataset as ats;
use kamu_core::{DatasetUpdateKind, DatasetUpdateKindResolver, ResolveDatasetUpdateKindError};
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;
use kamu_task_system::TaskErrorPayload;

use crate::FlowScopeDataset;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the controllers share whose `Task` resources update a dataset
pub(crate) struct DatasetUpdateTaskHelper {
    dataset_entry_service: Arc<dyn DatasetEntryService>,
    dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
}

impl DatasetUpdateTaskHelper {
    pub(crate) fn new(
        dataset_entry_service: Arc<dyn DatasetEntryService>,
        dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
    ) -> Self {
        Self {
            dataset_entry_service,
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
        let dataset_id = FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id();

        let Some(target) = self
            .dataset_entry_service
            .resolve_dataset_handle(&dataset_id.into(), None)
            .await
            .int_err()?
        else {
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

    /// The failure as the legacy task system records it
    pub(crate) fn map_failure(
        flow: &fs::FlowState,
        failed: odf::metadata::tasks::TaskOutcomeFailed,
    ) -> Result<ts::TaskError, InternalError> {
        if let Some(error) = &failed.error
            && let Some(head_moved) = ats::HeadMoved::from_task_error(error)
        {
            let head_moved = head_moved.int_err()?;
            return Ok(
                ats::TaskErrorDatasetCommit::RefMoved(ats::DatasetRefMovedError {
                    dataset_id: FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id(),
                    block_ref: odf::BlockRef::Head,
                    expected_block_hash: head_moved.expected_head,
                    actual_block_hash: head_moved.actual_head,
                })
                .into_task_error(),
            );
        }
        Ok(ts::TaskError::general(failed.message, failed.recoverable))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
