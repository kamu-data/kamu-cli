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
use kamu_adapter_task_dataset::{SyncDirection, SyncEndpointRules, SyncFromTaskKind};
use kamu_core::{
    DatasetPullSource,
    DatasetUpdateKind,
    DatasetUpdateKindResolver,
    PullResultUpToDate,
    RemoteDatasetUrlResolver,
    ResolveDatasetUpdateKindError,
    ResolveRemoteSourceError,
};
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;
use kamu_task_system::{TaskErrorPayload, TypedTaskKind as _};
use serde::de::DeserializeOwned;

use crate::FlowScopeDataset;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Shared by the controllers whose `Task` resources update a dataset
pub(crate) struct DatasetUpdateTaskHelper {
    dataset_entry_service: Arc<dyn DatasetEntryService>,
    dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
    remote_dataset_url_resolver: Arc<dyn RemoteDatasetUrlResolver>,
}

impl DatasetUpdateTaskHelper {
    pub(crate) fn new(
        dataset_entry_service: Arc<dyn DatasetEntryService>,
        dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
        remote_dataset_url_resolver: Arc<dyn RemoteDatasetUrlResolver>,
    ) -> Self {
        Self {
            dataset_entry_service,
            dataset_update_kind_resolver,
            remote_dataset_url_resolver,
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
        let Some(target) = FlowScopeDataset::new(&flow.flow_binding.scope)
            .resolve_handle(self.dataset_entry_service.as_ref())
            .await?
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

    /// A `SyncFrom` task that pulls `target` from its pull alias, with the
    /// node's credentials. `None` when the alias becomes a URL only by asking
    /// the remote, which a flow does not do inside its transaction, or when the
    /// URL is not one a task may hold: the legacy task system pulls such a
    /// dataset, or fails with the reason
    pub(crate) fn sync_from_task(
        &self,
        target: odf::metadata::datasets::DatasetHandle,
        remote_ref: odf::DatasetRefRemote,
    ) -> Result<Option<fs::FlowTaskRequest>, InternalError> {
        let url = match self
            .remote_dataset_url_resolver
            .resolve_dataset_url_without_calls(&remote_ref)
        {
            Ok(Some(url)) => url,
            Ok(None)
            | Err(
                ResolveRemoteSourceError::ByIdUnsupported(_)
                | ResolveRemoteSourceError::RepositoryNotFound(_),
            ) => return Ok(None),
            Err(ResolveRemoteSourceError::Internal(e)) => return Err(e),
        };
        let source = DatasetPullSource { remote_ref, url }.to_sync_endpoint();
        if let Err(e) = SyncEndpointRules::check(&source.url, None, true, SyncDirection::Pull) {
            tracing::info!(reason = %e, "The pull alias is left to the legacy task system");
            return Ok(None);
        }

        Ok(Some(fs::FlowTaskRequest {
            account: target.account.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(SyncFromTaskKind::spec(
                &odf::metadata::tasks::TaskSpecSyncFrom {
                    name: None,
                    target: Some(target),
                    service_account: None,
                    on_no_op: None,
                    on_failure: None,
                    source,
                    force: None,
                },
            )?),
        }))
    }

    /// The result of a successful task that updated the dataset: a `SyncFrom`
    /// task, as the legacy task system records it, or a task whose payload is
    /// `P`
    pub(crate) fn updated_result<P>(
        success: odf::metadata::tasks::TaskOutcomeSuccess,
    ) -> Result<ts::TaskResult, InternalError>
    where
        P: DeserializeOwned + Into<ats::TaskResultDatasetUpdate>,
    {
        let update: ats::TaskResultDatasetUpdate =
            if ts::TaskPayload::success_kind(&success) == Some(ats::SyncResultPayload::KIND) {
                ts::TaskPayload::from_success::<ats::SyncResultPayload>(success)
                    .int_err()?
                    .into()
            } else {
                ts::TaskPayload::from_success::<P>(success)
                    .int_err()?
                    .into()
            };
        Ok(update.into_task_result())
    }

    /// The failure of a task that moves `HEAD`, as the legacy task system records
    /// it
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
        Ok(failed.into())
    }

    /// The result of a `NoOp` task when the dataset of the flow is synced from
    /// a pull alias, else `None`. The outcome does not tell the kind of the
    /// task, so the dataset is asked again
    pub(crate) async fn synced_up_to_date(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<ts::TaskResult>, InternalError> {
        let synced = match self.resolve_target(flow).await? {
            Some((_, DatasetUpdateKind::SyncFrom { .. })) => true,
            Some((_, DatasetUpdateKind::PollingIngest | DatasetUpdateKind::Transform)) | None => {
                false
            }
        };
        Ok(synced.then(|| {
            ats::TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::Sync).into_task_result()
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
