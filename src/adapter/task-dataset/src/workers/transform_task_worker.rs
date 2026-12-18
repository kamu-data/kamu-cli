// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use background_agent_host::CancellationToken;
use format_utils::truncate_to_json_len;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use job_hooks::JobHookError;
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
use kamu_task_system::{TaskErrorPayload, TaskPayload};
use kamu_task_system_services::{
    OnCancellation,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskJobHooks,
    TaskWorker,
};
use odf::metadata::tasks::TaskOutcome;

use crate::runners::TaskSpanOutcome;
use crate::{HeadMoved, InputDatasetCompacted, TransformResultPayload};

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
        let target = Self::target(execution)?;
        tracing::Span::current().record("target", tracing::field::display(&target));

        let transform_job = execution
            .catalog()
            .get_one::<dyn TransformJob>()
            .int_err()?;

        let mut run = 1;
        let result = loop {
            let hooks = TaskJobHooks::<TransformResultPayload>::new(execution);
            let attempt = TransformJobAttempt {
                operation_id: format!("{}-{run}", execution.attempt_id()),
                maybe_stored_plan: Self::stored_plan(execution),
                hooks: &hooks,
            };

            let result = tokio::select! {
                biased;

                () = shutdown.cancelled() => {
                    TaskSpanOutcome::ShutDown.record();
                    return Ok(TaskExecutionEnd::ShutDown);
                }
                () = execution.cancellation_requested() => {
                    Err(JobHookError::Stopped.into())
                }
                result = transform_job.run(&target, None, attempt) => result,
            };

            // Another writer changed the task, such as its labels
            if let Err(TransformJobError::Hook(JobHookError::Interrupted)) = result {
                execution.reload().await?;
                run += 1;
                continue;
            }
            break result;
        };

        Self::finish(execution, result).await?;
        Ok(TaskExecutionEnd::Finished)
    }
}

impl TransformTaskWorker {
    /// The failure's message comes from the engine, of any length. The limit
    /// leaves room for the rest of the outcome
    const MAX_ENGINE_MESSAGE_LEN: usize = 8 * 1024;

    fn target(execution: &TaskExecution) -> Result<odf::DatasetHandle, InternalError> {
        let target = execution
            .state()
            .spec()
            .target()
            .ok_or_else(|| InternalError::new("The transform task has no target"))?;
        Ok(odf::DatasetHandle::new(
            target.did.clone(),
            odf::DatasetAlias::new(
                Some(odf::AccountName::new_unchecked(
                    target.account.name.as_str(),
                )),
                odf::DatasetName::new_unchecked(target.name.as_str()),
            ),
            target.kind,
        ))
    }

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

    /// Ends the task as the job ended
    async fn finish(
        execution: &TaskExecution,
        result: Result<TransformResult, TransformJobError>,
    ) -> Result<(), TaskExecutionError> {
        let outcome = match result {
            // The job finished the task in the transaction that moved `HEAD`
            Ok(TransformResult::Updated { .. }) => {
                TaskSpanOutcome::Succeeded.record();
                return Ok(());
            }
            Err(TransformJobError::Hook(JobHookError::Stopped)) => {
                TaskSpanOutcome::Cancelled.record();
                return execution.cancel().await;
            }
            Ok(TransformResult::UpToDate) => Self::no_op(),
            Err(e) => {
                Self::outcome_of_error(e).inspect_err(|_| TaskSpanOutcome::Failed.record())?
            }
        };

        TaskSpanOutcome::from(&outcome).record();
        execution.finish(outcome, OnCancellation::Cancel).await
    }

    fn no_op() -> TaskOutcome {
        TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {})
    }

    /// What the task tells about a failed job. The details go to the log only:
    /// they may name datasets and files its readers may not see. An internal
    /// error is returned, for the agent to log and record
    fn outcome_of_error(error: TransformJobError) -> Result<TaskOutcome, InternalError> {
        let (message, recoverable, maybe_payload) = match &error {
            // The same for both: the task does not tell whether a dataset exists
            TransformJobError::NotFound(_) | TransformJobError::Access(_) => (
                "The dataset or one of its inputs does not exist, or the task may not use it"
                    .to_string(),
                false,
                None,
            ),
            TransformJobError::RefCASFailed(e) => (
                "The dataset was changed by another writer during the transform".to_string(),
                true,
                Some(
                    HeadMoved {
                        expected_head: e.expected.clone(),
                        actual_head: e.actual.clone(),
                    }
                    .to_task_error()
                    .int_err()?,
                ),
            ),
            TransformJobError::Elaborate(e) => match e {
                TransformElaborateError::InvalidInputInterval(e) => (
                    "An input dataset was compacted or reset, so the transform cannot continue \
                     from the data it processed last"
                        .to_string(),
                    false,
                    Some(
                        InputDatasetCompacted::new(e.input_dataset.id.clone())
                            .to_task_error()
                            .int_err()?,
                    ),
                ),
                TransformElaborateError::TransformNotDefined(_) => (
                    "The dataset does not define a transform".to_string(),
                    e.is_recoverable(),
                    None,
                ),
                TransformElaborateError::InputsChanged(_) => (
                    "The inputs of the transform were changed after it processed data".to_string(),
                    e.is_recoverable(),
                    None,
                ),
                // The derivative waits for its input, the same as when it is up to date
                TransformElaborateError::InputNotPulled(e) => {
                    tracing::info!(
                        input = %e.dataset_handle,
                        "Not processing because one of the inputs has no data yet",
                    );
                    return Ok(Self::no_op());
                }
                TransformElaborateError::Internal(_) => return Err(error.int_err()),
            },
            TransformJobError::Execute(e) => {
                let message = match e {
                    TransformExecuteError::EngineError(EngineError::InvalidQuery(e)) => format!(
                        "The engine rejected the query: {}",
                        truncate_to_json_len(e.message.clone(), Self::MAX_ENGINE_MESSAGE_LEN)
                    ),
                    TransformExecuteError::EngineError(
                        EngineError::ProcessError(_)
                        | EngineError::ContractError(_)
                        | EngineError::InternalError(_),
                    ) => "The engine failed to run the transform".to_string(),
                    TransformExecuteError::EngineProvisioningError(_) => {
                        "The engine could not be started".to_string()
                    }
                    TransformExecuteError::IncompatibleSchema(_) => {
                        "The output of the transform does not fit the schema of the dataset"
                            .to_string()
                    }
                    TransformExecuteError::CommitError(_) | TransformExecuteError::Internal(_) => {
                        return Err(error.int_err());
                    }
                };
                (message, e.is_recoverable(), None)
            }
            TransformJobError::Hook(_) | TransformJobError::Internal(_) => {
                return Err(error.int_err());
            }
        };

        if recoverable {
            tracing::error!(?error, error_msg = %error, "Transform failed");
        } else {
            tracing::warn!(?error, error_msg = %error, "Transform failed");
        }
        Ok(TaskOutcome::Failed(
            odf::metadata::tasks::TaskOutcomeFailed {
                message,
                recoverable,
                error: maybe_payload,
            },
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
