// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_core::{
    CompactionError,
    CompactionJob,
    CompactionJobAttempt,
    CompactionOptions,
    CompactionPlanningError,
    CompactionResult,
};
use kamu_task_system_services::{TaskExecution, TaskJobHooks};
use odf::metadata::tasks::TaskOutcome;
use serde::Serialize;

use crate::workers::JobTaskOutcome;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the workers of hard compaction and of reset to metadata share: both run
/// `CompactionJob`, with other options and another form of the result
pub(crate) struct CompactionTaskHelper;

impl CompactionTaskHelper {
    pub(crate) async fn run_job<TResultPayload>(
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        options: CompactionOptions,
        operation_id: String,
    ) -> Result<CompactionResult, CompactionError>
    where
        TResultPayload: for<'r> TryFrom<&'r CompactionResult, Error = InternalError> + Serialize,
    {
        let compaction_job = execution
            .catalog()
            .get_one::<dyn CompactionJob>()
            .int_err()?;
        let hooks = TaskJobHooks::<TResultPayload>::new(execution);
        let attempt = CompactionJobAttempt {
            operation_id,
            // The job plans at the current head
            maybe_stored_plan: None,
            hooks: &hooks,
        };
        compaction_job.run(target, options, None, attempt).await
    }

    pub(crate) fn outcome_of(
        result: Result<CompactionResult, CompactionError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        let error = match result {
            Ok(CompactionResult::Success { .. }) => return Ok(None),
            Ok(CompactionResult::NothingToDo) => return Ok(Some(JobTaskOutcome::no_op())),
            Err(e) => e,
        };

        let outcome = match &error {
            // The same for both: the task does not tell whether a dataset exists
            CompactionError::NotFound(_)
            | CompactionError::Access(_)
            | CompactionError::Planning(CompactionPlanningError::Access(_)) => {
                JobTaskOutcome::failed(
                    &error,
                    "The dataset does not exist, or the task may not use it",
                    false,
                )
            }
            CompactionError::RefCASFailed(e) => JobTaskOutcome::failed_by_moved_head(
                e,
                "The dataset was changed by another writer during the task",
            )?,
            CompactionError::Planning(CompactionPlanningError::InvalidDatasetKind(e)) => {
                JobTaskOutcome::failed(e, "Only a root dataset can be compacted", false)
            }
            CompactionError::Planning(CompactionPlanningError::Internal(_))
            | CompactionError::Execution(_)
            | CompactionError::Hook(_)
            | CompactionError::Internal(_) => return Err(error.int_err()),
        };
        Ok(Some(outcome))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
