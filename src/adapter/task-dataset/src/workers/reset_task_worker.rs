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
use kamu_core::{
    ResetError,
    ResetExecutionError,
    ResetJob,
    ResetJobAttempt,
    ResetPlanningError,
    ResetResult,
};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::TaskResourceSpec;
use kamu_task_system_services::{
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskJobHooks,
    TaskWorker,
};
use odf::metadata::tasks::{TaskOutcome, TaskSpec};

use crate::workers::{JobTaskOutcome, JobTaskWorker};
use crate::{HeadMoved, ResetHeadNotFound, ResetResultPayload};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs `Reset` tasks: each moves `HEAD` of a dataset to another of its blocks
#[dill::component(pub)]
pub struct ResetTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for ResetTaskWorker {
    const KIND: &'static str = "Reset";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.Reset";

    #[tracing::instrument(level = "info", name = ResetTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for ResetTaskWorker {
    type JobResult = ResetResult;
    type JobError = ResetError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<ResetResult, ResetError> {
        let TaskResourceSpec::Odf(TaskSpec::Reset(spec)) = execution.state().spec() else {
            return Err(InternalError::new("The task is not a reset").into());
        };
        let reset_job = execution.catalog().get_one::<dyn ResetJob>().int_err()?;
        let hooks = TaskJobHooks::<ResetResultPayload>::new(execution);
        let attempt = ResetJobAttempt {
            operation_id,
            maybe_stored_plan: None,
            hooks: &hooks,
        };
        reset_job
            .run(
                target,
                spec.new_block_hash.as_ref(),
                spec.old_block_hash.as_ref(),
                attempt,
            )
            .await
    }

    fn outcome_of(
        result: Result<ResetResult, ResetError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        use odf::dataset::SetChainRefError as E;

        let error = match result {
            Ok(result) if result.is_unchanged() => return Ok(Some(JobTaskOutcome::no_op())),
            Ok(_) => return Ok(None),
            Err(e) => e,
        };

        let outcome = match &error {
            // The same for both: the task does not tell whether a dataset exists
            ResetError::NotFound(_)
            | ResetError::Access(_)
            | ResetError::Execution(ResetExecutionError::SetReferenceFailed(E::Access(_))) => {
                JobTaskOutcome::failed(
                    &error,
                    "The dataset does not exist, or the task may not use it",
                    false,
                )
            }
            // The spec names the expected head, so a retry fails the same way
            ResetError::Planning(ResetPlanningError::OldHeadMismatch(e)) => {
                JobTaskOutcome::failed_with(
                    e,
                    "The dataset is not at the block that the reset expects",
                    false,
                    &HeadMoved {
                        expected_head: Some(e.old_head.clone()),
                        actual_head: Some(e.current_head.clone()),
                    },
                )?
            }
            ResetError::Execution(ResetExecutionError::SetReferenceFailed(E::CASFailed(e))) => {
                JobTaskOutcome::failed_by_moved_head(
                    e,
                    "The dataset was changed by another writer during the reset",
                )?
            }
            ResetError::Execution(ResetExecutionError::SetReferenceFailed(E::BlockNotFound(e))) => {
                JobTaskOutcome::failed_with(
                    e,
                    "The dataset has no block to reset to with the given hash",
                    false,
                    &ResetHeadNotFound {
                        new_block_hash: e.hash.clone(),
                    },
                )?
            }
            ResetError::Planning(ResetPlanningError::Internal(_))
            | ResetError::Execution(ResetExecutionError::SetReferenceFailed(E::Internal(_)))
            | ResetError::Hook(_)
            | ResetError::Internal(_) => return Err(error.int_err()),
        };
        Ok(Some(outcome))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
