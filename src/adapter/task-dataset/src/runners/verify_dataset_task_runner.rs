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
use kamu_core::{VerificationError, VerificationOptions, VerifyJob};
use kamu_task_system::*;
use kamu_task_system_services::TaskSpanOutcome;

use crate::{
    TaskDefinitionDatasetVerify,
    TaskErrorDatasetVerify,
    TaskResultDatasetVerify,
    VerifyTaskWorker,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn TaskRunner)]
#[dill::meta(TaskRunnerMeta {
    task_type: TaskDefinitionDatasetVerify::TASK_TYPE,
})]
pub struct VerifyDatasetTaskRunner {
    verify_job: Arc<dyn VerifyJob>,
}

#[common_macros::method_names_consts]
impl VerifyDatasetTaskRunner {
    #[tracing::instrument(name = VerifyDatasetTaskRunner_run_verify, level = "info", skip_all, fields(target = %task_verify.target, outcome))]
    async fn run_verify(
        &self,
        task_verify: TaskDefinitionDatasetVerify,
    ) -> Result<TaskOutcome, InternalError> {
        let options = VerificationOptions {
            replay_transformations: task_verify.replay_transform,
            ..VerificationOptions::default()
        };
        let verification = self
            .verify_job
            .run_whole_chain(task_verify.target.clone(), &options, None)
            .await;
        let outcome = match verification.outcome {
            Ok(chain) => Ok(TaskOutcome::Success(
                TaskResultDatasetVerify {
                    verify_result: chain.into(),
                }
                .into_task_result(),
            )),
            Err(e) => Self::failed_outcome(&task_verify.target, e),
        };
        TaskSpanOutcome::from(&outcome).record();
        outcome
    }

    /// Maps the error to the outcome the worker of `Verify` tasks gives it
    fn failed_outcome(
        target: &odf::DatasetHandle,
        error: VerificationError,
    ) -> Result<TaskOutcome, InternalError> {
        let odf::metadata::tasks::TaskOutcome::Failed(failed) =
            VerifyTaskWorker::failed_outcome(target, error)?
        else {
            return Err(InternalError::new("A failed verification did not fail"));
        };
        Ok(TaskOutcome::Failed(TaskErrorDatasetVerify::task_error_of(
            failed,
        )?))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl TaskRunner for VerifyDatasetTaskRunner {
    async fn run_task(
        &self,
        task_definition: TaskDefinition,
    ) -> Result<TaskOutcome, InternalError> {
        let task_verify = task_definition
            .downcast::<TaskDefinitionDatasetVerify>()
            .expect("Mismatched task type for VerifyDatasetTaskRunner");

        self.run_verify(*task_verify).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
