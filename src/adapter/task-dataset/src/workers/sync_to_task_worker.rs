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
use kamu_core::{SyncOptions, SyncResult, SyncToJob, SyncToJobAttempt, SyncToJobError};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::{SyncDirection, TaskPayload, TaskResourceSpec};
use kamu_task_system_services::{
    OnCancellation,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskJobHooks,
    TaskWorker,
};
use odf::metadata::tasks::TaskOutcome;

use crate::SyncResultPayload;
use crate::workers::{
    JobTaskOutcome,
    JobTaskWorker,
    SyncTaskEndpoint,
    SyncTaskError,
    SyncTaskOutcome,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Pushes a local dataset to a remote one through [`SyncToJob`]. The remote
/// commits the push, so the task records its success afterwards, also when its
/// cancellation was requested meanwhile: a push cannot be taken back. A later
/// attempt follows the saved plan
#[dill::component(pub)]
pub struct SyncToTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for SyncToTaskWorker {
    const KIND: &'static str = "SyncTo";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.SyncTo";

    #[tracing::instrument(level = "info", name = SyncToTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for SyncToTaskWorker {
    type JobResult = SyncResult;
    type JobError = SyncToTaskError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<SyncResult, SyncToTaskError> {
        let TaskResourceSpec::Odf(odf::metadata::tasks::TaskSpec::SyncTo(spec)) =
            execution.state().spec()
        else {
            return Err(InternalError::new("The task is not a push").into());
        };
        let endpoint =
            SyncTaskEndpoint::resolve(execution, &spec.destination, SyncDirection::Push).await?;

        let sync_to_job = execution.catalog().get_one::<dyn SyncToJob>().int_err()?;
        let hooks = TaskJobHooks::<SyncResultPayload>::new(execution);
        let attempt = SyncToJobAttempt {
            operation_id,
            maybe_stored_plan: Self::stored_plan(execution),
            hooks: &hooks,
        };
        let options = SyncOptions {
            create_if_not_exists: spec.create_if_not_exists(),
            force: spec.force(),
            ..SyncOptions::default()
        };
        sync_to_job
            .run(
                target,
                endpoint.remote_ref,
                &endpoint.access,
                options,
                None,
                attempt,
            )
            .await
            .map_err(SyncTaskError::Job)
    }

    fn outcome_of(
        target: &odf::DatasetHandle,
        result: Result<SyncResult, SyncToTaskError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        match result {
            Ok(result @ SyncResult::Updated { .. }) => {
                let payload = SyncResultPayload::try_from(&result)?;
                Ok(Some(TaskPayload::to_success(&payload).int_err()?))
            }
            Ok(SyncResult::UpToDate) => Ok(Some(JobTaskOutcome::no_op())),
            Err(e) => Self::failed_outcome(target, e).map(Some),
        }
    }

    fn on_cancellation(outcome: &TaskOutcome) -> OnCancellation {
        match outcome {
            TaskOutcome::Success(_) => OnCancellation::Finish,
            TaskOutcome::NoOp(_) | TaskOutcome::Failed(_) | TaskOutcome::Cancelled(_) => {
                OnCancellation::Cancel
            }
        }
    }
}

impl SyncToTaskWorker {
    /// The outcome of a failed push, which the runner of the legacy task
    /// system records too
    pub(crate) fn failed_outcome(
        target: &odf::DatasetHandle,
        error: SyncToTaskError,
    ) -> Result<TaskOutcome, InternalError> {
        let outcome = match &error {
            SyncTaskError::Endpoint(e) => match SyncTaskOutcome::failed_by_endpoint(e) {
                Some(outcome) => outcome,
                None => return Err(error.int_err()),
            },
            SyncTaskError::Job(e) => match e {
                SyncToJobError::SourceNotFound(e) => {
                    JobTaskOutcome::failed_by_missing_dataset(e, target)?
                }
                SyncToJobError::Access(e) => JobTaskOutcome::failed_by_access(e, target)?,
                SyncToJobError::Sync(e) => SyncTaskOutcome::failed_by_sync(e, SyncDirection::Push)?,
                SyncToJobError::Hook(_) => return Err(error.int_err()),
            },
        };
        Ok(outcome)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) type SyncToTaskError = SyncTaskError<SyncToJobError>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
