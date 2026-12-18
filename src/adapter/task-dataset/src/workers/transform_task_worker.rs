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
use kamu_core::engine::EngineError;
use kamu_core::{
    TransformElaborateError,
    TransformExecuteError,
    TransformJob,
    TransformJobAttempt,
    TransformJobError,
    TransformPlanPayload,
    TransformResult,
};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::TaskPayload;
use kamu_task_system_services::{
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskJobHooks,
    TaskWorker,
};
use odf::metadata::tasks::TaskOutcome;

use crate::workers::{JobTaskOutcome, JobTaskWorker};
use crate::{InputDatasetCompacted, TransformResultPayload};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs the next transform of a derivative through [`TransformJob`], which
/// commits it together with the success of the task
#[dill::component(pub)]
pub struct TransformTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for TransformTaskWorker {
    const KIND: &'static str = "Transform";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.Transform";

    #[tracing::instrument(level = "info", name = TransformTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for TransformTaskWorker {
    type JobResult = TransformResult;
    type JobError = TransformJobError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<TransformResult, TransformJobError> {
        let transform_job = execution
            .catalog()
            .get_one::<dyn TransformJob>()
            .int_err()?;
        let hooks = TaskJobHooks::<TransformResultPayload>::new(execution);
        let attempt = TransformJobAttempt {
            operation_id,
            maybe_stored_plan: Self::stored_plan(execution),
            hooks: &hooks,
        };
        transform_job.run(target, None, attempt).await
    }

    fn outcome_of(
        result: Result<TransformResult, TransformJobError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        let error = match result {
            Ok(TransformResult::Updated { .. }) => return Ok(None),
            Ok(TransformResult::UpToDate) => return Ok(Some(JobTaskOutcome::no_op())),
            Err(e) => e,
        };

        let outcome = match &error {
            // The same for both: the task does not tell whether a dataset exists
            TransformJobError::NotFound(_) | TransformJobError::Access(_) => {
                JobTaskOutcome::failed(
                    &error,
                    "The dataset or one of its inputs does not exist, or the task may not use it",
                    false,
                )
            }
            TransformJobError::RefCASFailed(e) => JobTaskOutcome::failed_by_moved_head(
                e,
                "The dataset was changed by another writer during the transform",
            )?,
            TransformJobError::Elaborate(e) => match e {
                TransformElaborateError::InvalidInputInterval(e) => JobTaskOutcome::failed_with(
                    e,
                    "An input dataset was compacted or reset, so the transform cannot continue \
                     from the data it processed last",
                    false,
                    &InputDatasetCompacted::new(e.input_dataset.id.clone()),
                )?,
                TransformElaborateError::TransformNotDefined(_) => JobTaskOutcome::failed(
                    e,
                    "The dataset does not define a transform",
                    e.is_recoverable(),
                ),
                TransformElaborateError::InputsChanged(_) => JobTaskOutcome::failed(
                    e,
                    "The inputs of the transform were changed after it processed data",
                    e.is_recoverable(),
                ),
                // The derivative waits for its input, the same as when it is up to date
                TransformElaborateError::InputNotPulled(e) => {
                    tracing::info!(
                        input = %e.dataset_handle,
                        "Not processing because one of the inputs has no data yet",
                    );
                    JobTaskOutcome::no_op()
                }
                TransformElaborateError::Internal(_) => return Err(error.int_err()),
            },
            TransformJobError::Execute(e) => {
                let message = match e {
                    // The engine's own message may name columns of the inputs
                    TransformExecuteError::EngineError(EngineError::InvalidQuery(_)) => {
                        "The engine rejected the query"
                    }
                    TransformExecuteError::EngineError(
                        EngineError::ProcessError(_)
                        | EngineError::ContractError(_)
                        | EngineError::InternalError(_),
                    ) => "The engine failed to run the transform",
                    TransformExecuteError::EngineProvisioningError(_) => {
                        "The engine could not be started"
                    }
                    TransformExecuteError::IncompatibleSchema(_) => {
                        "The output of the transform does not fit the schema of the dataset"
                    }
                    TransformExecuteError::CommitError(_) | TransformExecuteError::Internal(_) => {
                        return Err(error.int_err());
                    }
                };
                JobTaskOutcome::failed(e, message, e.is_recoverable())
            }
            TransformJobError::Hook(_) | TransformJobError::Internal(_) => {
                return Err(error.int_err());
            }
        };
        Ok(Some(outcome))
    }
}

impl TransformTaskWorker {
    /// The plan an earlier run saved
    fn stored_plan(execution: &TaskExecution) -> Option<TransformPlanPayload> {
        let plan = execution
            .state()
            .status()
            .conditions
            .get::<odf::metadata::tasks::TaskPlan>()?;
        match plan.and_then(TaskPayload::from_plan) {
            Ok(plan) => Some(plan),
            Err(e) => {
                tracing::error!(error = ?e, error_msg = %e, "Stored transform plan could not be read, planning afresh");
                None
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
