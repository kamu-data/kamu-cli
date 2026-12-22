// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use background_agent_host::CancellationToken;
use internal_error::InternalError;
use job_hooks::{JobError, JobHookError, MAX_INTERRUPTED_TRIES};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::TaskPayload;
use kamu_task_system_services::{
    OnCancellation,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskSpanOutcome,
};
use odf::metadata::tasks::TaskOutcome;
use serde::de::DeserializeOwned;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A worker whose tasks run the job of a dataset operation
#[async_trait::async_trait]
pub(crate) trait JobTaskWorker: Sync {
    type JobResult: Send;
    type JobError: JobError + Send;

    /// Runs the job with [`TaskJobHooks`](kamu_task_system_services::TaskJobHooks).
    /// The run stages everything under `operation_id`
    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<Self::JobResult, Self::JobError>;

    /// The outcome of a job that committed nothing, or `None` for a result it
    /// committed, as its commit hook finished the task already. An internal
    /// error is returned, for the agent to log and record
    fn outcome_of(
        target: &odf::DatasetHandle,
        result: Result<Self::JobResult, Self::JobError>,
    ) -> Result<Option<TaskOutcome>, InternalError>;

    /// What finishing with `outcome` does when cancellation of the task was
    /// requested in the meantime
    fn on_cancellation(_outcome: &TaskOutcome) -> OnCancellation {
        OnCancellation::Cancel
    }

    /// The plan an earlier run saved, if it reads as `TPlan`
    fn stored_plan<TPlan: DeserializeOwned>(execution: &TaskExecution) -> Option<TPlan> {
        let plan = execution
            .state()
            .status()
            .conditions
            .get::<odf::metadata::tasks::TaskPlan>()?;
        match plan.and_then(TaskPayload::from_plan) {
            Ok(plan) => Some(plan),
            Err(e) => {
                tracing::error!(error = ?e, error_msg = %e, "Stored plan could not be read, planning afresh");
                None
            }
        }
    }

    /// Runs the job to its end and ends the task as it ended. Records `target`
    /// and `outcome` on the current span, which must declare both
    async fn execute_job(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        let target: odf::DatasetHandle = execution
            .state()
            .spec()
            .target()
            .ok_or_else(|| InternalError::new("The task has no target"))?
            .clone()
            .into();
        tracing::Span::current().record("target", tracing::field::display(&target));

        let mut run = 1;
        let result = loop {
            let operation_id = format!("{}-{run}", execution.attempt_id());
            let result = tokio::select! {
                biased;

                () = shutdown.cancelled() => {
                    TaskSpanOutcome::ShutDown.record();
                    return Ok(TaskExecutionEnd::ShutDown);
                }
                () = execution.cancellation_requested() => {
                    Err(JobHookError::Stopped.into())
                }
                result = self.run_job(execution, &target, operation_id) => result,
            };

            // Another writer changed the task, such as its labels
            if run < MAX_INTERRUPTED_TRIES
                && let Err(e) = &result
                && let Some(JobHookError::Interrupted) = e.hook_error()
            {
                execution.reload().await?;
                run += 1;
                continue;
            }
            break result;
        };

        if let Err(e) = &result
            && let Some(JobHookError::Stopped) = e.hook_error()
        {
            TaskSpanOutcome::Cancelled.record();
            execution.cancel().await?;
            return Ok(TaskExecutionEnd::Finished);
        }

        match Self::outcome_of(&target, result).inspect_err(|_| TaskSpanOutcome::Failed.record())? {
            Some(outcome) => {
                TaskSpanOutcome::from(&outcome).record();
                let on_cancellation = Self::on_cancellation(&outcome);
                execution.finish(outcome, on_cancellation).await?;
            }
            None => TaskSpanOutcome::Succeeded.record(),
        }
        Ok(TaskExecutionEnd::Finished)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
