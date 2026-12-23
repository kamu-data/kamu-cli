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
    VerificationError,
    VerificationOptions,
    VerifiedChain,
    VerifyJob,
    VerifyTransformError,
    VerifyTransformExecuteError,
    VerifyTransformPlanError,
};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::{TaskPayload, TaskResourceSpec};
use kamu_task_system_services::{
    JobTaskWorker,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskWorker,
};
use thiserror::Error;

use crate::{
    InputDatasetCompacted,
    JobTaskOutcome,
    VerificationFailed,
    VerificationProblem,
    VerifyResultPayload,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs `Verify` tasks: each checks the integrity of a dataset and, when asked
/// to, replays its transforms. It changes nothing
#[dill::component(pub)]
pub struct VerifyTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for VerifyTaskWorker {
    const KIND: &'static str = "Verify";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.Verify";

    #[tracing::instrument(level = "info", name = VerifyTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for VerifyTaskWorker {
    type JobResult = VerifiedChain;
    type JobError = VerifyTaskError;

    /// The job stages nothing and takes no hooks: a later attempt verifies the
    /// dataset anew, as it is by then
    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        _operation_id: String,
    ) -> Result<VerifiedChain, VerifyTaskError> {
        let options = Self::options(execution)?;
        let verify_job = execution.catalog().get_one::<dyn VerifyJob>().int_err()?;
        let result = verify_job
            .run_whole_chain(target.clone(), &options, None)
            .await;
        Ok(result.outcome?)
    }

    fn outcome_of(
        target: &odf::DatasetHandle,
        result: Result<VerifiedChain, VerifyTaskError>,
    ) -> Result<Option<odf::metadata::tasks::TaskOutcome>, InternalError> {
        let outcome = match result {
            Ok(chain) => TaskPayload::to_success(&VerifyResultPayload::from(chain)).int_err()?,
            Err(VerifyTaskError::Verification(e)) => Self::failed_outcome(target, e)?,
            Err(e @ (VerifyTaskError::Hook(_) | VerifyTaskError::Internal(_))) => {
                return Err(e.int_err());
            }
        };
        Ok(Some(outcome))
    }
}

impl VerifyTaskWorker {
    fn options(execution: &TaskExecution) -> Result<VerificationOptions, InternalError> {
        let TaskResourceSpec::Odf(odf::metadata::tasks::TaskSpec::Verify(spec)) =
            execution.state().spec()
        else {
            return Err(InternalError::new("The task is not a verification"));
        };
        Ok(VerificationOptions {
            check_integrity: true,
            check_logical_hashes: true,
            replay_transformations: spec.replay_transform.unwrap_or(false),
        })
    }

    pub(crate) fn failed_outcome(
        target: &odf::DatasetHandle,
        error: VerificationError,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        use VerificationError as E;
        use VerificationProblem as Problem;
        use VerifyTransformError as Transform;
        use VerifyTransformExecuteError as ExecuteError;
        use VerifyTransformPlanError as PlanError;

        let (problem, block_hash, message) = match &error {
            E::DatasetNotFound(e)
            | E::VerifyTransform(Transform::Plan(PlanError::InputNotFound(e))) => {
                return JobTaskOutcome::failed_by_missing_dataset(e, target);
            }
            E::Access(e) | E::VerifyTransform(Transform::Plan(PlanError::Access(e))) => {
                return JobTaskOutcome::failed_by_access(e, target);
            }

            E::BlockNotFound(e)
            | E::VerifyTransform(Transform::Plan(PlanError::BlockNotFound(e))) => (
                Problem::BlockNotFound,
                &e.hash,
                "A block of the dataset is missing",
            ),
            E::BlockVersion(e)
            | E::VerifyTransform(Transform::Plan(PlanError::BlockVersion(e))) => (
                Problem::BlockVersion,
                &e.hash,
                "A block of the dataset has a version that is not supported",
            ),
            E::BlockMalformed(e)
            | E::VerifyTransform(Transform::Plan(PlanError::BlockMalformed(e))) => (
                Problem::BlockMalformed,
                &e.hash,
                "A block of the dataset is malformed",
            ),
            E::DataDoesNotMatchMetadata(e) => (
                Problem::DataDoesNotMatchMetadata,
                &e.block_hash,
                "A data file of the dataset is missing or does not match its block",
            ),
            E::CheckpointDoesNotMatchMetadata(e) => (
                Problem::CheckpointDoesNotMatchMetadata,
                &e.block_hash,
                "A checkpoint of the dataset is missing or does not match its block",
            ),
            E::VerifyTransform(Transform::Execute(ExecuteError::DataNotReproducible(e))) => (
                Problem::TransformNotReproducible,
                &e.block_hash,
                "Replaying a transform gave another result than the dataset has",
            ),

            E::VerifyTransform(Transform::Plan(PlanError::InvalidInputInterval(e))) => {
                return JobTaskOutcome::failed_with(
                    e,
                    "The history of an input dataset does not have the blocks that a transform \
                     read, so it cannot be replayed",
                    false,
                    &InputDatasetCompacted::new(e.input_dataset.id.clone()),
                );
            }
            E::VerifyTransform(Transform::Plan(PlanError::InputNotPulled(e))) => {
                return Ok(JobTaskOutcome::failed(
                    e,
                    "An input dataset has no data yet, so the transforms cannot be replayed",
                    true,
                ));
            }
            E::VerifyTransform(Transform::Plan(PlanError::InputsChanged(e))) => {
                return Ok(JobTaskOutcome::failed(
                    e,
                    "A block of the dataset names an input that its transform does not have",
                    false,
                ));
            }
            E::VerifyTransform(Transform::Execute(ExecuteError::EngineError(e))) => {
                return Ok(JobTaskOutcome::failed_by_engine(e));
            }
            E::VerifyTransform(Transform::Execute(ExecuteError::EngineProvisioningError(e))) => {
                return Ok(JobTaskOutcome::failed_by_engine_provisioning(e));
            }

            // The whole chain is verified, so there is no interval to be invalid
            E::RefNotFound(_)
            | E::InvalidInterval(_)
            | E::Internal(_)
            | E::VerifyTransform(
                Transform::Plan(
                    PlanError::RefNotFound(_)
                    | PlanError::InvalidInterval(_)
                    | PlanError::Internal(_),
                )
                | Transform::Execute(ExecuteError::Internal(_)),
            ) => return Err(error.int_err()),
        };

        let payload = VerificationFailed {
            problem,
            block_hash: block_hash.clone(),
        };
        JobTaskOutcome::failed_with(&error, message, false, &payload)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How a run of the job ended without a result. The job takes no hooks, so only
/// the worker stops it
#[derive(Debug, Error)]
pub enum VerifyTaskError {
    #[error(transparent)]
    Verification(#[from] VerificationError),

    #[error(transparent)]
    Hook(#[from] JobHookError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl JobError for VerifyTaskError {
    fn hook_error(&self) -> Option<&JobHookError> {
        if let Self::Hook(e) = self {
            Some(e)
        } else {
            None
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
