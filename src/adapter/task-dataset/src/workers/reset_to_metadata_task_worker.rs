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
use kamu_core::{CompactionError, CompactionOptions, CompactionResult};
use kamu_task_system_services::{TaskExecution, TaskExecutionEnd, TaskExecutionError, TaskWorker};
use odf::metadata::tasks::TaskOutcome;

use crate::ResetToMetadataResultPayload;
use crate::workers::{CompactionTaskHelper, JobTaskWorker};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs `ResetToMetadata` tasks: one reset of a dataset of any kind
#[dill::component(pub)]
pub struct ResetToMetadataTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for ResetToMetadataTaskWorker {
    const KIND: &'static str = "ResetToMetadata";
    const AGENT_NAME: &'static str =
        "dev.kamu.adapter.task-dataset.TaskWorkerAgent.ResetToMetadata";

    #[tracing::instrument(level = "info", name = ResetToMetadataTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for ResetToMetadataTaskWorker {
    type JobResult = CompactionResult;
    type JobError = CompactionError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<CompactionResult, CompactionError> {
        let options = CompactionOptions {
            max_slice_size: None,
            max_slice_records: None,
            keep_metadata_only: true,
        };
        CompactionTaskHelper::run_job::<ResetToMetadataResultPayload>(
            execution,
            target,
            options,
            operation_id,
        )
        .await
    }

    fn outcome_of(
        target: &odf::DatasetHandle,
        result: Result<CompactionResult, CompactionError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        CompactionTaskHelper::outcome_of(target, result)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
