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
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::TypedTaskKind;
use kamu_task_system_services::{
    JobTaskWorker,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskWorker,
};

use crate::{CompactionResultPayload, CompactionTaskHelper, CompactionTaskKind};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs `Compaction` tasks: one hard compaction of a root dataset
#[dill::component(pub)]
pub struct CompactionTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for CompactionTaskWorker {
    const KIND: &'static str = "Compaction";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.Compaction";

    #[tracing::instrument(level = "info", name = CompactionTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for CompactionTaskWorker {
    type JobResult = CompactionResult;
    type JobError = CompactionError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<CompactionResult, CompactionError> {
        let options = Self::options(execution)?;
        CompactionTaskHelper::run_job::<CompactionResultPayload>(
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
    ) -> Result<Option<odf::metadata::tasks::TaskOutcome>, InternalError> {
        CompactionTaskHelper::outcome_of(target, result)
    }
}

impl CompactionTaskWorker {
    fn options(execution: &TaskExecution) -> Result<CompactionOptions, InternalError> {
        let spec = CompactionTaskKind::read(execution.state().spec())?;
        Ok(CompactionOptions {
            max_slice_size: spec.max_slice_size.map(Into::into),
            max_slice_records: spec.max_slice_records,
            keep_metadata_only: false,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
