// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::Arc;

use background_agent_host::CancellationToken;
use chrono::TimeDelta;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::{ProbeOutcome, ProbeParams, TaskResourceSpec};
use time_source::SystemTimeSource;

use crate::{OnCancellation, TaskExecution, TaskExecutionEnd, TaskExecutionError, TaskWorker};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Waits as long as its spec asks, then finishes with the outcome it asks
/// for. Changes no data: it exercises the path every task takes
#[dill::component(pub)]
pub struct ProbeTaskWorker {
    time_source: Arc<dyn SystemTimeSource>,
}

#[async_trait::async_trait]
impl TaskWorker for ProbeTaskWorker {
    const KIND: &'static str = "Probe";
    const AGENT_NAME: &'static str = "dev.kamu.domain.task-system.TaskWorkerAgent.Probe";

    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        let TaskResourceSpec::Probe(spec) = execution.state().spec() else {
            return Err(InternalError::new("The task claimed as a probe is not one").into());
        };
        let duration = match spec.params.duration {
            Some(duration) => TimeDelta::from_std(*duration).int_err()?,
            None => TimeDelta::zero(),
        };

        tokio::select! {
            biased;

            () = shutdown.cancelled() => return Ok(TaskExecutionEnd::ShutDown),
            () = execution.cancellation_requested() => execution.cancel().await?,
            () = self.time_source.sleep(duration) => {
                let outcome = Self::outcome(&spec.params);
                execution.finish(outcome, OnCancellation::Cancel, |_| async { Ok(()) }).await?;
            }
        }
        Ok(TaskExecutionEnd::Finished)
    }
}

impl ProbeTaskWorker {
    fn outcome(params: &ProbeParams) -> odf::metadata::tasks::TaskOutcome {
        use odf::metadata::tasks::{
            TaskOutcome,
            TaskOutcomeFailed,
            TaskOutcomeNoOp,
            TaskOutcomeSuccess,
        };

        match params.outcome.unwrap_or(ProbeOutcome::Success) {
            ProbeOutcome::Success => TaskOutcome::Success(TaskOutcomeSuccess {
                entries: BTreeMap::new(),
            }),
            ProbeOutcome::NoOp => TaskOutcome::NoOp(TaskOutcomeNoOp {}),
            ProbeOutcome::Failed => TaskOutcome::Failed(TaskOutcomeFailed {
                message: "The probe's spec asks it to fail".to_string(),
                recoverable: params.recoverable.unwrap_or(false),
                error: None,
            }),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
