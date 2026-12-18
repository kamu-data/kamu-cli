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
    PollingIngestError,
    PollingIngestJob,
    PollingIngestJobAttempt,
    PollingIngestJobError,
    PollingIngestOptions,
    PollingIngestPlanError,
    PollingIngestResult,
    ScanMetadataError,
    TemplateError,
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
use odf::metadata::tasks::TaskOutcome;

use crate::PollingIngestResultPayload;
use crate::workers::{JobTaskOutcome, JobTaskWorker};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs one polling ingest iteration of a root dataset through
/// [`PollingIngestJob`], which commits it together with the success of the task
#[dill::component(pub)]
pub struct PollingIngestTaskWorker {}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for PollingIngestTaskWorker {
    const KIND: &'static str = "PollingIngest";
    const AGENT_NAME: &'static str = "dev.kamu.adapter.task-dataset.TaskWorkerAgent.PollingIngest";

    #[tracing::instrument(level = "info", name = PollingIngestTaskWorker_execute, skip_all, fields(target, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.execute_job(execution, shutdown).await
    }
}

#[async_trait::async_trait]
impl JobTaskWorker for PollingIngestTaskWorker {
    type JobResult = PollingIngestResult;
    type JobError = PollingIngestJobError;

    async fn run_job(
        &self,
        execution: &TaskExecution,
        target: &odf::DatasetHandle,
        operation_id: String,
    ) -> Result<PollingIngestResult, PollingIngestJobError> {
        let options = Self::options(execution)?;
        let polling_ingest_job = execution
            .catalog()
            .get_one::<dyn PollingIngestJob>()
            .int_err()?;
        let hooks = TaskJobHooks::<PollingIngestResultPayload>::new(execution);
        let attempt = PollingIngestJobAttempt {
            operation_id,
            // The job plans at the current head
            maybe_stored_plan: None,
            hooks: &hooks,
        };
        polling_ingest_job
            .run(target, options, None, None, attempt)
            .await
    }

    fn outcome_of(
        result: Result<PollingIngestResult, PollingIngestJobError>,
    ) -> Result<Option<TaskOutcome>, InternalError> {
        let error = match result {
            Ok(PollingIngestResult::Updated { .. }) => return Ok(None),
            Ok(PollingIngestResult::UpToDate { uncacheable }) => {
                tracing::info!(uncacheable, "Nothing new to ingest");
                return Ok(Some(JobTaskOutcome::no_op()));
            }
            Err(e) => e,
        };

        let outcome = match &error {
            // The same for both: the task does not tell whether a dataset exists
            PollingIngestJobError::NotFound(_) | PollingIngestJobError::Access(_) => {
                JobTaskOutcome::failed(
                    &error,
                    "The dataset does not exist, or the task may not use it",
                    false,
                )
            }
            PollingIngestJobError::RefCASFailed(e) => JobTaskOutcome::failed_by_moved_head(
                e,
                "The dataset was changed by another writer during the ingest",
            )?,
            PollingIngestJobError::Planning(e) => match e {
                PollingIngestPlanError::SourceNotDefined(_)
                | PollingIngestPlanError::ScanMetadata(ScanMetadataError::SourceNotFound(_)) => {
                    JobTaskOutcome::failed(
                        e,
                        "The dataset does not define a polling source",
                        e.is_recoverable(),
                    )
                }
                PollingIngestPlanError::ScanMetadata(
                    ScanMetadataError::HeadNotFound(_) | ScanMetadataError::Internal(_),
                )
                | PollingIngestPlanError::Internal(_) => return Err(error.int_err()),
            },
            PollingIngestJobError::Ingest(e) => match Self::ingest_error_message(e) {
                Some(message) => JobTaskOutcome::failed(e, message, e.is_recoverable()),
                None => return Err(error.int_err()),
            },
            PollingIngestJobError::Hook(_) | PollingIngestJobError::Internal(_) => {
                return Err(error.int_err());
            }
        };
        Ok(Some(outcome))
    }
}

impl PollingIngestTaskWorker {
    fn options(execution: &TaskExecution) -> Result<PollingIngestOptions, InternalError> {
        let TaskResourceSpec::PollingIngest(spec) = execution.state().spec() else {
            return Err(InternalError::new("The task is not a polling ingest"));
        };
        Ok(PollingIngestOptions {
            fetch_uncacheable: spec.params.fetch_uncacheable.unwrap_or_default(),
            target_records_per_slice: spec.params.target_records_per_slice,
            ..PollingIngestOptions::default()
        })
    }

    /// `None` for an internal error. An error's own message is not used: it may
    /// show a secret substituted into the source, such as a token in its URL.
    /// Names of variables and templates come from the source as it is written
    fn ingest_error_message(error: &PollingIngestError) -> Option<String> {
        let message = match error {
            PollingIngestError::Unreachable { .. } => "The source could not be reached",
            PollingIngestError::NotFound { .. } => "The source was not found",
            PollingIngestError::ImagePull(_) => {
                "The container image of the source could not be pulled"
            }
            PollingIngestError::ProcessError(_) => "The container of the source failed",
            PollingIngestError::PipeError(_) => "A prepare step of the source failed",
            PollingIngestError::InvalidFetchStep(_) => "The fetch step of the source is invalid",
            PollingIngestError::ParameterNotFound(e) => {
                return Some(format!("Environment variable {} is not set", e.name));
            }
            PollingIngestError::InvalidParameterFormat(e) => {
                return Some(format!(
                    "The value of environment variable {} is invalid",
                    e.name
                ));
            }
            PollingIngestError::TemplateError(TemplateError::ValueNotFound(e)) => {
                return Some(format!("No value is set for '{}'", e.template));
            }
            PollingIngestError::TemplateError(TemplateError::InvalidPattern(e)) => {
                return Some(format!(
                    "The source has an invalid template '{}'",
                    e.pattern
                ));
            }
            PollingIngestError::ReadError(_) => "The fetched data could not be read",
            PollingIngestError::BadInputSchema(_) => "The schema of the fetched data is invalid",
            PollingIngestError::IncompatibleSchema(_) => {
                "The fetched data does not fit the schema of the dataset"
            }
            PollingIngestError::MergeError(_) => {
                "The fetched data could not be merged into the dataset"
            }
            PollingIngestError::ExecutionError(_) => "The fetched data could not be processed",
            PollingIngestError::DataValidation(_) => "The fetched data is invalid",
            PollingIngestError::EngineProvisioningError(_) => "The engine could not be started",
            PollingIngestError::EngineError(EngineError::InvalidQuery(_)) => {
                "The engine rejected the preprocess query"
            }
            PollingIngestError::EngineError(
                EngineError::ProcessError(_)
                | EngineError::ContractError(_)
                | EngineError::InternalError(_),
            ) => "The engine failed to run the preprocess query",
            PollingIngestError::CommitError(_) | PollingIngestError::Internal(_) => return None,
        };
        Some(message.to_string())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
