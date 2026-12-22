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
    PullLocalTarget,
    SyncFromJob,
    SyncFromJobAttempt,
    SyncFromJobError,
    SyncOptions,
    SyncResult,
};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::{SyncDirection, TaskResourceSpec};
use kamu_task_system_services::{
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

/// Pulls a remote dataset into an existing local one through [`SyncFromJob`],
/// which commits it together with the success of the task
#[dill::component(pub)]
pub struct SyncFromTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for SyncFromTaskWorker {
    const KIND: &'static str = "SyncFrom";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.SyncFrom";

    #[tracing::instrument(level = "info", name = SyncFromTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for SyncFromTaskWorker {
    type JobResult = SyncResult;
    type JobError = SyncFromTaskError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<SyncResult, SyncFromTaskError> {
        let TaskResourceSpec::Odf(odf::metadata::tasks::TaskSpec::SyncFrom(spec)) =
            execution.state().spec()
        else {
            return Err(InternalError::new("The task is not a pull").into());
        };
        let endpoint =
            SyncTaskEndpoint::resolve(execution, &spec.source, SyncDirection::Pull).await?;

        let sync_from_job = execution.catalog().get_one::<dyn SyncFromJob>().int_err()?;
        let hooks = TaskJobHooks::<SyncResultPayload>::new(execution);
        let attempt = SyncFromJobAttempt {
            operation_id,
            maybe_stored_plan: None,
            hooks: &hooks,
        };
        let options = SyncOptions {
            create_if_not_exists: false,
            force: spec.force.unwrap_or_default(),
            ..SyncOptions::default()
        };
        sync_from_job
            .run(
                &PullLocalTarget::existing(target.clone()),
                &endpoint.remote_ref,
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
        result: Result<SyncResult, SyncFromTaskError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        let error = match result {
            Ok(SyncResult::Updated { .. }) => return Ok(None),
            Ok(SyncResult::UpToDate) => return Ok(Some(JobTaskOutcome::no_op())),
            Err(e) => e,
        };

        let outcome = match &error {
            SyncTaskError::Endpoint(e) => match SyncTaskOutcome::failed_by_endpoint(e) {
                Some(outcome) => outcome,
                None => return Err(error.int_err()),
            },
            SyncTaskError::Job(e) => match e {
                SyncFromJobError::TargetDeleted(e) => {
                    JobTaskOutcome::failed_by_missing_dataset(e, target)?
                }
                SyncFromJobError::Access(e) => JobTaskOutcome::failed_by_access(e, target)?,
                SyncFromJobError::Sync(e) => {
                    SyncTaskOutcome::failed_by_sync(e, SyncDirection::Pull)?
                }
                SyncFromJobError::Hook(_) => return Err(error.int_err()),
            },
        };
        Ok(Some(outcome))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type SyncFromTaskError = SyncTaskError<SyncFromJobError>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
