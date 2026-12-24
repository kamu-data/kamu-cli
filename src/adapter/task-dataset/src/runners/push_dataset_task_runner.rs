// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use kamu_core::{SyncOptions, SyncResult, SyncToJob, SyncToJobAttempt, SyncToJobError};
use kamu_task_system::*;
use kamu_task_system_services::TaskSpanOutcome;

use crate::{
    SyncResultPayload,
    SyncTaskEndpoint,
    SyncTaskError,
    TaskDefinitionDatasetPush,
    TaskResultDatasetPush,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn TaskRunner)]
#[dill::meta(TaskRunnerMeta {
    task_type: TaskDefinitionDatasetPush::TASK_TYPE,
})]
pub struct PushDatasetTaskRunner {
    catalog: dill::Catalog,
    sync_to_job: Arc<dyn SyncToJob>,
}

#[common_macros::method_names_consts]
impl PushDatasetTaskRunner {
    #[tracing::instrument(name = PushDatasetTaskRunner_run_push, level = "info", skip_all, fields(target = %task_push.target, outcome))]
    async fn run_push(
        &self,
        task_push: TaskDefinitionDatasetPush,
    ) -> Result<TaskOutcome, InternalError> {
        let outcome = match self.push(&task_push).await {
            Ok(result) => Self::succeeded_outcome(&result),
            Err(e) => Self::failed_outcome(&task_push.target, e),
        };
        TaskSpanOutcome::from(&outcome).record();
        outcome
    }

    async fn push(
        &self,
        task_push: &TaskDefinitionDatasetPush,
    ) -> Result<SyncResult, SyncTaskError<SyncToJobError>> {
        let endpoint = SyncTaskEndpoint::resolve_for_legacy_flow(
            &self.catalog,
            &task_push.destination,
            task_push.started_by_administrator,
        )
        .await?;
        let options = SyncOptions {
            create_if_not_exists: task_push.create_if_not_exists,
            force: task_push.force,
            ..SyncOptions::default()
        };
        self.sync_to_job
            .run(
                &task_push.target,
                endpoint.remote_ref,
                &endpoint.access,
                options,
                None,
                SyncToJobAttempt::untracked(),
            )
            .await
            .map_err(SyncTaskError::Job)
    }

    fn succeeded_outcome(result: &SyncResult) -> Result<TaskOutcome, InternalError> {
        let sync_result = match result {
            SyncResult::Updated { .. } => Some(SyncResultPayload::try_from(result)?),
            SyncResult::UpToDate => None,
        };
        Ok(TaskOutcome::Success(
            TaskResultDatasetPush { sync_result }.into_task_result(),
        ))
    }

    /// Maps the error to the message and recoverability the worker of `SyncTo`
    /// tasks gives it
    fn failed_outcome(
        target: &odf::DatasetHandle,
        error: SyncTaskError<SyncToJobError>,
    ) -> Result<TaskOutcome, InternalError> {
        let odf::metadata::tasks::TaskOutcome::Failed(failed) = error.into_outcome(target)? else {
            return Err(InternalError::new("A failed push did not fail"));
        };
        Ok(TaskOutcome::Failed(TaskError::general(
            failed.message,
            failed.recoverable,
        )))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl TaskRunner for PushDatasetTaskRunner {
    async fn run_task(
        &self,
        task_definition: TaskDefinition,
    ) -> Result<TaskOutcome, InternalError> {
        let task_push = task_definition
            .downcast::<TaskDefinitionDatasetPush>()
            .expect("Mismatched task type for PushDatasetTaskRunner");

        self.run_push(*task_push).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
