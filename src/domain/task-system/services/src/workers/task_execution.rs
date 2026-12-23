// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::future::Future;
use std::sync::Arc;

use background_agent_host::CancellationToken;
use chrono::TimeDelta;
use database_common::transaction;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{DeclarativeResourceState, ResourceConditionsPatch, ResourceID};
use kamu_resources_services::{ConflictRetry, ResourceProcessingError};
use kamu_task_system::{
    ClaimToken,
    ClaimedTaskQueueEntry,
    ExecutionAttemptsExhausted,
    TaskErrorPayload,
    TaskExecutionIdentityMode,
    TaskPayload,
    TaskResourceState,
};
use serde::de::DeserializeOwned;
use time_source::SystemTimeSource;

use crate::{
    TaskExecutionEnd,
    TaskExecutionParentCatalog,
    TaskQueueError,
    TaskQueueService,
    TaskSpanOutcome,
    TaskWorkerMetrics,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The run of a claimed task, from its claim to the end of the claim: the
/// worker does the work through it, and the agent ends it when the worker did
/// not. Every write runs only while the claim is held, so an execution that
/// outlived its claim changes nothing. A write runs in a transaction of its own
/// and is redone on the current state of the task when another writer
/// interrupts it. The methods ending in `_in` join a transaction of the caller
/// and leave redoing it to the caller, which [`Self::redo_interrupted`] does
pub struct TaskExecution {
    /// For the changes of the task itself, which the node makes
    catalog: dill::Catalog,
    /// For the work of the task. `None` when it is not to be run
    work_catalog: Option<dill::Catalog>,
    time_source: Arc<dyn SystemTimeSource>,
    entry: ClaimedTaskQueueEntry,
    state: TaskResourceState,
}

impl TaskExecution {
    /// How often [`Self::cancellation_requested`] reads the task
    pub const CANCELLATION_CHECK_INTERVAL: TimeDelta = TimeDelta::seconds(5);

    /// Starts the run of a task just claimed. `catalog` opens the transactions
    /// of the task's own changes and holds the [`TaskExecutionParentCatalog`]
    /// its work is resolved from. `state` is the task as the claim recorded it
    pub(crate) fn start(
        catalog: dill::Catalog,
        time_source: Arc<dyn SystemTimeSource>,
        entry: ClaimedTaskQueueEntry,
        state: TaskResourceState,
        mode_of_node_tasks: TaskExecutionIdentityMode,
        metrics: Arc<TaskWorkerMetrics>,
    ) -> Result<Self, InternalError> {
        let work_catalog = catalog
            .get_one::<TaskExecutionParentCatalog>()
            .int_err()?
            .execution_catalog(&state, mode_of_node_tasks, metrics)?;
        Ok(Self {
            catalog,
            work_catalog: Some(work_catalog),
            time_source,
            entry,
            state,
        })
    }

    /// For a claim made earlier, only to end it: no worker may run it.
    /// `catalog` as in [`Self::start`]
    pub(crate) async fn load(
        catalog: dill::Catalog,
        time_source: Arc<dyn SystemTimeSource>,
        entry: ClaimedTaskQueueEntry,
    ) -> Result<Self, InternalError> {
        let state = Self::read(&catalog, &entry).await?;
        Ok(Self {
            catalog,
            work_catalog: None,
            time_source,
            entry,
            state,
        })
    }

    pub fn id(&self) -> &ResourceID {
        &self.entry.entry().task_id
    }

    /// The task as its claim, [`Self::save_conditions`] or [`Self::reload`] last
    /// saw it
    pub fn state(&self) -> &TaskResourceState {
        &self.state
    }

    /// The plan an earlier run saved, if it reads as `TPlan`
    pub fn stored_plan<TPlan: DeserializeOwned>(&self) -> Option<TPlan> {
        let plan = self
            .state
            .status()
            .conditions
            .get::<odf::metadata::tasks::TaskPlan>()?;
        match plan.and_then(TaskPayload::from_plan) {
            Ok(plan) => Some(plan),
            Err(e) => {
                tracing::error!(error = ?e, error_msg = %e, "Stored plan could not be read, planning afresh");
                None
            }
        }
    }

    /// Reads the task again, after a write in the caller's transaction was
    /// interrupted
    pub async fn reload(&mut self) -> Result<(), InternalError> {
        self.state = Self::read(&self.catalog, &self.entry).await?;
        Ok(())
    }

    /// Resolves what the worker needs for this execution, with the principal
    /// that the task runs as. It belongs to no transaction
    ///
    /// # Panics
    /// If the execution only ends an earlier claim
    pub fn catalog(&self) -> &dill::Catalog {
        self.work_catalog
            .as_ref()
            .expect("An execution that only ends a claim runs no work")
    }

    /// Identifies this execution among all executions of the task. Whatever it
    /// stages goes to a destination derived from the ID, so that a later
    /// attempt neither reads nor overwrites it
    pub fn attempt_id(&self) -> &ClaimToken {
        &self.entry.claim().claim_token
    }

    /// Writes conditions of the task, such as its plan or progress, also when
    /// the deletion of the task was requested
    pub async fn save_conditions(
        &mut self,
        patch: &ResourceConditionsPatch,
    ) -> Result<TaskContinuation, TaskExecutionError> {
        self.state = self
            .redo_interrupted(|| async {
                transaction!(
                    |task_queue_service: Arc<TaskQueueService>| -> Result<_, TaskQueueError> {
                        self.write_conditions(&task_queue_service, patch).await
                    }
                )
            })
            .await?;

        Ok(Self::continuation(&self.state))
    }

    /// [`Self::save_conditions`] in the transaction of `task_queue_service`
    pub async fn save_conditions_in(
        &self,
        task_queue_service: &TaskQueueService,
        patch: &ResourceConditionsPatch,
    ) -> Result<TaskContinuation, TaskQueueError> {
        let state = self.write_conditions(task_queue_service, patch).await?;
        Ok(Self::continuation(&state))
    }

    /// Completes once the deletion of the task was requested, to race against
    /// long work
    pub async fn cancellation_requested(&self) {
        if Self::is_cancellation_requested(&self.state) {
            return;
        }
        loop {
            self.time_source
                .sleep(Self::CANCELLATION_CHECK_INTERVAL)
                .await;
            match Self::read(&self.catalog, &self.entry).await {
                Ok(state) if Self::is_cancellation_requested(&state) => return,
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(
                        task_id = %self.id(),
                        error = ?error,
                        error_msg = %error,
                        "Task could not be checked for cancellation, retrying later"
                    );
                }
            }
        }
    }

    /// Runs `work` until it ends, `shutdown` stops the agent or cancellation of
    /// the task is requested. A requested cancellation cancels the task. A
    /// shutdown or a cancellation is recorded as the outcome of the current
    /// span
    pub async fn run_until_stopped<T>(
        &self,
        shutdown: &CancellationToken,
        work: impl Future<Output = T>,
    ) -> Result<RunUntilStopped<T>, TaskExecutionError> {
        tokio::select! {
            biased;

            () = shutdown.cancelled() => {
                TaskSpanOutcome::ShutDown.record();
                Ok(RunUntilStopped::Stopped(TaskExecutionEnd::ShutDown))
            }
            () = self.cancellation_requested() => {
                self.cancel().await?;
                TaskSpanOutcome::Cancelled.record();
                Ok(RunUntilStopped::Stopped(TaskExecutionEnd::Finished))
            }
            done = work => Ok(RunUntilStopped::Done(done)),
        }
    }

    /// [`Self::run_until_stopped`] for work that a cancellation must not cut
    /// short: only `shutdown` stops it
    pub async fn run_until_shutdown<T>(
        shutdown: &CancellationToken,
        work: impl Future<Output = T>,
    ) -> RunUntilStopped<T> {
        tokio::select! {
            biased;

            () = shutdown.cancelled() => {
                TaskSpanOutcome::ShutDown.record();
                RunUntilStopped::Stopped(TaskExecutionEnd::ShutDown)
            }
            done = work => RunUntilStopped::Done(done),
        }
    }

    /// Records the outcome, ends the claim and requests the deletion of the
    /// task. `on_cancellation` decides what happens when cancellation was
    /// requested, up to the moment the transaction commits
    pub async fn finish(
        &self,
        outcome: odf::metadata::tasks::TaskOutcome,
        on_cancellation: OnCancellation,
    ) -> Result<(), TaskExecutionError> {
        self.redo_interrupted(|| async {
            transaction!(
                |task_queue_service: Arc<TaskQueueService>| -> Result<_, TaskQueueError> {
                    let _ = self
                        .write_outcome(
                            &task_queue_service,
                            outcome.clone(),
                            on_cancellation,
                            Some(Self::cancelled()),
                        )
                        .await?;
                    Ok(())
                }
            )
        })
        .await
    }

    /// [`Self::finish`] in the transaction of `task_queue_service`, so that the
    /// outcome and the caller's own changes are kept or lost together. With
    /// [`OnCancellation::Cancel`] it writes nothing when cancellation was
    /// requested, and says so: the caller then rolls its changes back and calls
    /// [`Self::cancel`]
    pub async fn finish_in(
        &self,
        task_queue_service: &TaskQueueService,
        outcome: odf::metadata::tasks::TaskOutcome,
        on_cancellation: OnCancellation,
    ) -> Result<TaskContinuation, TaskQueueError> {
        self.write_outcome(task_queue_service, outcome, on_cancellation, None)
            .await
    }

    /// Records `outcome` and ends the claim. When `on_cancellation` cancels a
    /// task whose cancellation was requested, it records
    /// `maybe_cancelled_outcome` instead, or writes nothing without one
    async fn write_outcome(
        &self,
        task_queue_service: &TaskQueueService,
        outcome: odf::metadata::tasks::TaskOutcome,
        on_cancellation: OnCancellation,
        maybe_cancelled_outcome: Option<odf::metadata::tasks::TaskOutcome>,
    ) -> Result<TaskContinuation, TaskQueueError> {
        let task = task_queue_service.load_claimed(&self.entry).await?;
        let outcome = match on_cancellation {
            OnCancellation::Cancel if Self::is_cancellation_requested(&task) => {
                let Some(cancelled_outcome) = maybe_cancelled_outcome else {
                    return Ok(TaskContinuation::CancellationRequested);
                };
                cancelled_outcome
            }
            OnCancellation::Cancel | OnCancellation::Finish => outcome,
        };
        let now = self.time_source.now();
        task_queue_service
            .finish(&task, self.attempt_id(), outcome, now)
            .await?;
        Ok(TaskContinuation::Continue)
    }

    /// Finishes the task as cancelled
    pub async fn cancel(&self) -> Result<(), TaskExecutionError> {
        self.finish(Self::cancelled(), OnCancellation::Finish).await
    }

    /// Fails the task, recoverably, for an execution that returned an error: an
    /// answer, not a crash. A task whose deletion was requested ends as cancelled
    pub(crate) async fn fail(&self, error: &InternalError) -> Result<(), TaskExecutionError> {
        // Says no more than that, with no typed error as no worker classified
        // it: the agent logs the details, which are not for the readers of the
        // task
        let outcome =
            odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
                message: error.to_string(),
                recoverable: true,
                error: None,
            });
        self.finish(outcome, OnCancellation::Cancel).await
    }

    /// Queues the task again after its execution crashed, counting the attempt,
    /// or fails it, recoverably, once `max_reschedule_attempts` were counted. A
    /// task whose deletion was requested ends as cancelled
    pub(crate) async fn reschedule_after_crash(
        &self,
        last_error: &str,
        max_reschedule_attempts: u32,
    ) -> Result<(), TaskExecutionError> {
        let reschedule_attempts = self.entry.entry().reschedule_attempts;
        if reschedule_attempts < max_reschedule_attempts {
            return self.requeue(true).await;
        }

        let attempts = reschedule_attempts.saturating_add(1);
        let message = format!("Task execution crashed too many times: {attempts}");
        let payload = ExecutionAttemptsExhausted {
            attempts,
            last_error: last_error.to_string(),
        };
        self.finish(Self::failed(message, &payload)?, OnCancellation::Cancel)
            .await
    }

    /// Queues the task again after a shutdown stopped its execution, which
    /// counts no attempt. A task whose deletion was requested ends as cancelled
    pub(crate) async fn release_on_shutdown(&self) -> Result<(), TaskExecutionError> {
        self.requeue(false).await
    }

    async fn requeue(&self, count_attempt: bool) -> Result<(), TaskExecutionError> {
        self.redo_interrupted(|| async {
            transaction!(
                |task_queue_service: Arc<TaskQueueService>| -> Result<_, TaskQueueError> {
                    let task = task_queue_service.load_claimed(&self.entry).await?;
                    let claim_token = self.attempt_id();
                    if Self::is_cancellation_requested(&task) {
                        let now = self.time_source.now();
                        task_queue_service
                            .finish(&task, claim_token, Self::cancelled(), now)
                            .await
                    } else {
                        task_queue_service
                            .requeue(&task, claim_token, count_attempt)
                            .await?;
                        Ok(())
                    }
                }
            )
        })
        .await
    }

    async fn write_conditions(
        &self,
        task_queue_service: &TaskQueueService,
        patch: &ResourceConditionsPatch,
    ) -> Result<TaskResourceState, TaskQueueError> {
        let task = task_queue_service.load_claimed(&self.entry).await?;
        task_queue_service.update_conditions(&task, patch).await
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

    async fn read(
        catalog: &dill::Catalog,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<TaskResourceState, InternalError> {
        transaction!(
            #[catalog(catalog)]
            |task_queue_service: Arc<TaskQueueService>| -> Result<_, InternalError> {
                task_queue_service.load(&entry.entry().task_id).await
            }
        )
    }

    fn continuation(state: &TaskResourceState) -> TaskContinuation {
        if Self::is_cancellation_requested(state) {
            TaskContinuation::CancellationRequested
        } else {
            TaskContinuation::Continue
        }
    }

    fn is_cancellation_requested(state: &TaskResourceState) -> bool {
        state.headers().deletion_requested_at.is_some()
    }

    /// Runs `write`, a transaction of the caller that changes the task, again
    /// for as long as other writers interrupt it, up to a limit
    pub async fn redo_interrupted<T, F, Fut>(&self, write: F) -> Result<T, TaskExecutionError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, TaskQueueError>>,
    {
        ConflictRetry::run(self.id(), || async {
            match write().await {
                Ok(written) => Ok(Ok(written)),
                // Final: the claim does not come back
                Err(TaskQueueError::ClaimLost) => Ok(Err(TaskExecutionError::ClaimLost)),
                Err(TaskQueueError::Interrupted) => Err(ResourceProcessingError::Interrupted),
                Err(TaskQueueError::Internal(err)) => Err(err.into()),
            }
        })
        .await?
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How work raced against a shutdown and a cancellation ended
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunUntilStopped<T> {
    /// The work ended, with its output
    Done(T),
    /// The work was cut short; the worker returns the end
    Stopped(TaskExecutionEnd),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What [`TaskExecution::finish`] does when cancellation was requested
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnCancellation {
    /// The task ends as cancelled
    Cancel,
    /// The outcome is recorded all the same: for work that can no longer be
    /// taken back
    Finish,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a write tells the worker about the task
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskContinuation {
    Continue,
    /// The worker stops and calls [`TaskExecution::cancel`], or finishes normally
    /// when its changes can no longer be taken back
    CancellationRequested,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TaskExecutionError {
    /// The claim is no longer held: the worker stops at once, and returns the
    /// error
    #[error("Task claim lost")]
    ClaimLost,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
