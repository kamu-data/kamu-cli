// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;

use internal_error::{InternalError, ResultIntoInternal};
use job_hooks::{JobHookError, JobHooks};
use kamu_resources::ResourceConditionsPatch;
use kamu_task_system::TaskPayload;
use serde::Serialize;

use crate::{OnCancellation, TaskContinuation, TaskExecution, TaskQueueError, TaskQueueService};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Records the progress of a job on the task that runs it: its plan when it is
/// made, and its success together with what the job commits. Stops the job
/// when cancellation of the task was requested or its claim was lost.
///
/// `TResultPayload` is the stored form of the job's result
pub struct TaskJobHooks<'a, TResultPayload> {
    execution: &'a TaskExecution,
    _result_payload: PhantomData<fn() -> TResultPayload>,
}

impl<'a, TResultPayload> TaskJobHooks<'a, TResultPayload> {
    pub fn new(execution: &'a TaskExecution) -> Self {
        Self {
            execution,
            _result_payload: PhantomData,
        }
    }

    fn answer(written: Result<TaskContinuation, TaskQueueError>) -> Result<(), JobHookError> {
        match written {
            Ok(TaskContinuation::Continue) => Ok(()),
            Ok(TaskContinuation::CancellationRequested) | Err(TaskQueueError::ClaimLost) => {
                Err(JobHookError::Stopped)
            }
            Err(TaskQueueError::Interrupted) => Err(JobHookError::Interrupted),
            Err(TaskQueueError::Internal(e)) => Err(e.into()),
        }
    }
}

#[async_trait::async_trait]
impl<TPlan, TResult, TResultPayload> JobHooks<TPlan, TResult> for TaskJobHooks<'_, TResultPayload>
where
    TPlan: Serialize + Sync,
    TResult: Sync,
    TResultPayload: for<'r> TryFrom<&'r TResult, Error = InternalError> + Serialize,
{
    async fn on_planned(
        &self,
        transaction_catalog: &dill::Catalog,
        plan: &TPlan,
    ) -> Result<(), JobHookError> {
        let task_queue_service = transaction_catalog
            .get_one::<TaskQueueService>()
            .int_err()?;
        let patch = ResourceConditionsPatch::new().set(TaskPayload::to_plan(plan).int_err()?);

        Self::answer(
            self.execution
                .save_conditions_in(&task_queue_service, &patch)
                .await,
        )
    }

    async fn on_commit(
        &self,
        transaction_catalog: &dill::Catalog,
        result: &TResult,
    ) -> Result<(), JobHookError> {
        let task_queue_service = transaction_catalog
            .get_one::<TaskQueueService>()
            .int_err()?;
        let outcome = TaskPayload::to_success(&TResultPayload::try_from(result)?).int_err()?;

        Self::answer(
            self.execution
                .finish_in(&task_queue_service, outcome, OnCancellation::Cancel)
                .await,
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
