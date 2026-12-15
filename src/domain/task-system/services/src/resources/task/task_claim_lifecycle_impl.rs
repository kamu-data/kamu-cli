// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::{
    ClaimedTaskQueueEntry,
    ExecutionAttemptsExhausted,
    TaskClaimDecision,
    TaskClaimLifecycle,
    TaskClaimLifecycleError,
    TaskErrorPayload,
    TaskInternalError,
    TaskResourceState,
    TaskWorkersConfig,
};
use time_source::SystemTimeSource;

use crate::{TaskQueueTransitionError, TaskQueueTransitions};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What happens to a `Task` as the worker runtime claims it and its execution
/// ends without an outcome
#[dill::component(pub)]
#[dill::interface(dyn TaskClaimLifecycle)]
pub struct TaskClaimLifecycleImpl {
    transitions: Arc<TaskQueueTransitions>,
    config: Arc<TaskWorkersConfig>,
    time_source: Arc<dyn SystemTimeSource>,
}

#[async_trait::async_trait]
impl TaskClaimLifecycle for TaskClaimLifecycleImpl {
    async fn on_claim(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<TaskClaimDecision, TaskClaimLifecycleError> {
        let task = self.transitions.load(&entry.entry().task_id).await?;
        // The task controller cancels it
        if task.headers().deletion_requested_at.is_some() {
            return Ok(TaskClaimDecision::Refuse);
        }
        match self.transitions.start(&task, self.time_source.now()).await {
            Ok(_) => Ok(TaskClaimDecision::Accept),
            Err(TaskQueueTransitionError::Interrupted) => Err(TaskClaimLifecycleError::Interrupted),
            Err(err @ TaskQueueTransitionError::ClaimLost) => Err(err.int_err().into()),
            Err(TaskQueueTransitionError::Internal(err)) => Err(err.into()),
        }
    }

    async fn on_error(
        &self,
        entry: &ClaimedTaskQueueEntry,
        error: &InternalError,
    ) -> Result<(), TaskClaimLifecycleError> {
        Self::unless_ended(entry, self.fail(entry, error).await)
    }

    async fn on_panic(
        &self,
        entry: &ClaimedTaskQueueEntry,
        // Only in the log, as the details of an error: not for the readers of the
        // task, and of any length
        _panic_message: &str,
    ) -> Result<(), TaskClaimLifecycleError> {
        let last_error = "The execution panicked".to_string();
        Self::unless_ended(entry, self.reschedule_after_crash(entry, last_error).await)
    }

    async fn on_shutdown(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<(), TaskClaimLifecycleError> {
        Self::unless_ended(entry, self.release_on_shutdown(entry).await)
    }

    async fn on_abandoned(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<(), TaskClaimLifecycleError> {
        let last_error = "The execution was cut off before it ended".to_string();
        Self::unless_ended(entry, self.reschedule_after_crash(entry, last_error).await)
    }
}

impl TaskClaimLifecycleImpl {
    /// An execution may end its claim itself and then panic or return an
    /// error: what it recorded stands
    fn unless_ended(
        entry: &ClaimedTaskQueueEntry,
        result: Result<(), TaskQueueTransitionError>,
    ) -> Result<(), TaskClaimLifecycleError> {
        match result {
            Ok(()) => Ok(()),
            Err(TaskQueueTransitionError::ClaimLost) => {
                tracing::warn!(
                    task_id = %entry.entry().task_id,
                    "Task execution had already ended its claim"
                );
                Ok(())
            }
            Err(TaskQueueTransitionError::Interrupted) => Err(TaskClaimLifecycleError::Interrupted),
            Err(TaskQueueTransitionError::Internal(err)) => Err(err.into()),
        }
    }

    async fn fail(
        &self,
        entry: &ClaimedTaskQueueEntry,
        error: &InternalError,
    ) -> Result<(), TaskQueueTransitionError> {
        let task = self.transitions.load_claimed(entry).await?;
        // Says no more than that: the runtime logs the details, which are not
        // for the readers of the task
        let message = error.to_string();
        let payload = TaskInternalError {
            message: message.clone(),
        };
        self.finish(&task, entry, Self::failed(message, &payload)?)
            .await
    }

    async fn reschedule_after_crash(
        &self,
        entry: &ClaimedTaskQueueEntry,
        last_error: String,
    ) -> Result<(), TaskQueueTransitionError> {
        let task = self.transitions.load_claimed(entry).await?;
        if task.headers().deletion_requested_at.is_some() {
            return self.finish(&task, entry, Self::cancelled()).await;
        }

        let reschedule_attempts = entry.entry().reschedule_attempts;
        if reschedule_attempts < self.config.max_reschedule_attempts {
            self.transitions
                .requeue(&task, &entry.claim().claim_token, true)
                .await?;
            return Ok(());
        }

        let attempts = reschedule_attempts.saturating_add(1);
        let message = format!("Task execution crashed too many times: {attempts}");
        let payload = ExecutionAttemptsExhausted {
            attempts,
            last_error,
        };
        self.finish(&task, entry, Self::failed(message, &payload)?)
            .await
    }

    async fn release_on_shutdown(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<(), TaskQueueTransitionError> {
        let task = self.transitions.load_claimed(entry).await?;
        if task.headers().deletion_requested_at.is_some() {
            return self.finish(&task, entry, Self::cancelled()).await;
        }
        self.transitions
            .requeue(&task, &entry.claim().claim_token, false)
            .await?;
        Ok(())
    }

    async fn finish(
        &self,
        task: &TaskResourceState,
        entry: &ClaimedTaskQueueEntry,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<(), TaskQueueTransitionError> {
        let claim_token = &entry.claim().claim_token;
        self.transitions
            .finish(task, claim_token, outcome, self.time_source.now())
            .await
    }

    fn cancelled() -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::Cancelled(odf::metadata::tasks::TaskOutcomeCancelled {})
    }

    /// Recoverable: the same task may succeed when it is run again
    fn failed(
        message: String,
        payload: &impl TaskErrorPayload,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        Ok(odf::metadata::tasks::TaskOutcome::Failed(
            odf::metadata::tasks::TaskOutcomeFailed {
                message,
                recoverable: true,
                error: Some(payload.to_task_error().int_err()?),
            },
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
