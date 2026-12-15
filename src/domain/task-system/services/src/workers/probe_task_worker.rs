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
use dill::CatalogWeakRef;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::{
    ClaimedTaskQueueEntry,
    ProbeOutcome,
    ProbeParams,
    TaskExecutionEnd,
    TaskResourceSpec,
    TaskWorker,
};
use time_source::SystemTimeSource;

use crate::{ClaimedTask, ClaimedTaskError, OnCancellation};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Waits as long as its spec asks, then finishes with the outcome it asks
/// for. Changes no data: it exercises the path every task takes
#[dill::component(pub)]
pub struct ProbeTaskWorker {
    // Weak, as the agent holding the worker is a singleton
    catalog: CatalogWeakRef,
    time_source: Arc<dyn SystemTimeSource>,
}

#[async_trait::async_trait]
impl TaskWorker for ProbeTaskWorker {
    const KIND: &'static str = "Probe";
    const AGENT_NAME: &'static str = "dev.kamu.domain.task-system.TaskWorkerAgent.Probe";

    async fn execute(
        &self,
        entry: ClaimedTaskQueueEntry,
        cancel: CancellationToken,
    ) -> Result<TaskExecutionEnd, InternalError> {
        let task =
            ClaimedTask::load(self.catalog.upgrade(), self.time_source.clone(), entry).await?;
        let TaskResourceSpec::Probe(spec) = task.state().spec() else {
            return Err(InternalError::new("The task claimed as a probe is not one"));
        };
        let duration = match spec.params.duration {
            Some(duration) => TimeDelta::from_std(*duration).int_err()?,
            None => TimeDelta::zero(),
        };

        let ended = tokio::select! {
            biased;

            () = cancel.cancelled() => return Ok(TaskExecutionEnd::Cancelled),
            () = task.cancellation_requested() => task.cancel().await,
            () = self.time_source.sleep(duration) => {
                task.finish(Self::outcome(&spec.params), OnCancellation::Cancel, |_| async { Ok(()) }).await
            }
        };
        match ended {
            Ok(()) | Err(ClaimedTaskError::ClaimLost) => Ok(TaskExecutionEnd::Finished),
            Err(ClaimedTaskError::Internal(err)) => Err(err),
        }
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
