// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use background_agent_host::CancellationToken;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use job_hooks::{JobError, JobHookError};
use kamu_core::{
    PullLocalTarget,
    SyncError,
    SyncFromJob,
    SyncFromJobAttempt,
    SyncFromJobError,
    SyncOptions,
    SyncRefMovedError,
    SyncResult,
};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::{SyncDirection, TaskResourceSpec};
use kamu_task_system_services::{
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskJobHooks,
    TaskWorker,
};
use odf::metadata::tasks::TaskOutcome;
use thiserror::Error;

use crate::SyncResultPayload;
use crate::workers::{JobTaskOutcome, JobTaskWorker, SyncTaskEndpoint, SyncTaskEndpointError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Pulls a remote dataset into an existing local one through [`SyncFromJob`],
/// which commits it together with the success of the task
#[dill::component(pub)]
pub struct SyncFromTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for SyncFromTaskWorker {
    const KIND: &'static str = "SyncFrom";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.SyncFrom";

    #[tracing::instrument(level = "info", name = SyncFromTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for SyncFromTaskWorker {
    type JobResult = SyncResult;
    type JobError = SyncFromTaskError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<SyncResult, SyncFromTaskError> {
        let TaskResourceSpec::Odf(odf::metadata::tasks::TaskSpec::SyncFrom(spec)) =
            execution.state().spec()
        else {
            return Err(InternalError::new("The task is not a pull").into());
        };
        let endpoint =
            SyncTaskEndpoint::resolve(execution, &spec.source, SyncDirection::Pull).await?;

        let sync_from_job = execution.catalog().get_one::<dyn SyncFromJob>().int_err()?;
        let hooks = TaskJobHooks::<SyncResultPayload>::new(execution);
        let attempt = SyncFromJobAttempt {
            operation_id,
            maybe_stored_plan: None,
            hooks: &hooks,
        };
        let options = SyncOptions {
            create_if_not_exists: false,
            force: spec.force.unwrap_or_default(),
            ..SyncOptions::default()
        };
        Ok(sync_from_job
            .run(
                &PullLocalTarget::existing(target.clone()),
                &endpoint.remote_ref,
                &endpoint.access,
                options,
                None,
                attempt,
            )
            .await?)
    }

    fn outcome_of(
        target: &odf::DatasetHandle,
        result: Result<SyncResult, SyncFromTaskError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        let error = match result {
            Ok(SyncResult::Updated { .. }) => return Ok(None),
            Ok(SyncResult::UpToDate) => return Ok(Some(JobTaskOutcome::no_op())),
            Err(e) => e,
        };

        let outcome = match &error {
            SyncFromTaskError::Endpoint(e) => match e {
                // The reason names the URL and the rule, which every reader of the task sees
                SyncTaskEndpointError::Rejected(e) => {
                    JobTaskOutcome::failed(e, format!("The task may not sync: {e}"), false)
                }
                SyncTaskEndpointError::CredentialNotFound(_) => JobTaskOutcome::failed(
                    e,
                    "A credential that the task names does not exist, or the task may not use it",
                    false,
                ),
                SyncTaskEndpointError::InvalidCredential => {
                    JobTaskOutcome::failed(e, e.to_string(), false)
                }
                SyncTaskEndpointError::Internal(_) => return Err(error.int_err()),
            },
            SyncFromTaskError::Job(e) => match e {
                SyncFromJobError::TargetDeleted(e) => {
                    JobTaskOutcome::failed_by_missing_dataset(e, target)?
                }
                SyncFromJobError::Access(e) => JobTaskOutcome::failed_by_access(e, target)?,
                SyncFromJobError::Sync(e) => Self::sync_failed(e)?,
                SyncFromJobError::Hook(_) => return Err(error.int_err()),
            },
        };
        Ok(Some(outcome))
    }
}

impl SyncFromTaskWorker {
    /// An error's own message is not used, as it may name the remote's
    /// internals
    fn sync_failed(error: &SyncError) -> Result<TaskOutcome, InternalError> {
        let message = match error {
            SyncError::RefMoved(SyncRefMovedError {
                reported: Some(moved),
                ..
            }) => {
                return JobTaskOutcome::failed_by_moved_head(
                    moved,
                    "The dataset was changed by another writer during the pull",
                );
            }
            SyncError::RefMoved(SyncRefMovedError { reported: None, .. }) => {
                return Ok(JobTaskOutcome::failed(
                    error,
                    "The dataset was changed by another writer during the pull",
                    true,
                ));
            }
            SyncError::Access(_) => "The remote refused access to the dataset",
            SyncError::DatasetNotFound(_) => "The remote dataset does not exist",
            SyncError::DatasetsDiverged(_) => {
                "The histories of the local and the remote dataset have diverged"
            }
            SyncError::DestinationAhead(_) => "The local dataset is ahead of the remote one",
            SyncError::DatasetIdMismatch(_) => "The remote dataset is a different dataset",
            SyncError::Corrupted(_) => "The remote dataset is corrupted",
            SyncError::UnsupportedProtocol(_)
            | SyncError::UnsupportedIpfsStorageType(_)
            | SyncError::RemoteByIdUnsupported(_)
            | SyncError::RepositoryNotFound(_)
            | SyncError::InvalidDestination(_) => "The URL of the remote dataset is not supported",
            SyncError::RefCollision(_)
            | SyncError::NameCollision(_)
            | SyncError::CreateDatasetFailed(_)
            | SyncError::OverwriteSeedBlock(_)
            | SyncError::Internal(_) => "The sync with the remote failed",
        };
        Ok(JobTaskOutcome::failed(
            error,
            message,
            error.is_recoverable(),
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub(crate) enum SyncFromTaskError {
    #[error(transparent)]
    Endpoint(#[from] SyncTaskEndpointError),

    #[error(transparent)]
    Job(#[from] SyncFromJobError),
}

impl From<InternalError> for SyncFromTaskError {
    fn from(e: InternalError) -> Self {
        Self::Endpoint(e.into())
    }
}

impl From<JobHookError> for SyncFromTaskError {
    fn from(e: JobHookError) -> Self {
        Self::Job(e.into())
    }
}

impl JobError for SyncFromTaskError {
    fn hook_error(&self) -> Option<&JobHookError> {
        match self {
            Self::Job(e) => e.hook_error(),
            Self::Endpoint(_) => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
