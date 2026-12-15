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

use chrono::TimeDelta;
use database_common::transaction;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{DeclarativeResourceState, ResourceConditionsPatch};
use kamu_task_system::{ClaimToken, ClaimedTaskQueueEntry, TaskResourceState};
use time_source::SystemTimeSource;

use crate::{TaskQueueTransitionError, TaskQueueTransitions};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A worker's view of the task it claimed. Every write runs in a transaction
/// of its own and only while the claim is held, so an execution that outlived
/// its claim changes nothing. A write another writer interrupts is redone on
/// the current state of the task
pub struct ClaimedTask {
    catalog: dill::Catalog,
    time_source: Arc<dyn SystemTimeSource>,
    entry: ClaimedTaskQueueEntry,
    state: TaskResourceState,
}

impl ClaimedTask {
    /// How often [`Self::cancellation_requested`] reads the task
    pub const CANCELLATION_CHECK_INTERVAL: TimeDelta = TimeDelta::seconds(5);

    /// Attempts at a write in a row that others may interrupt before it fails
    const MAX_WRITE_ATTEMPTS: usize = 10;

    /// `catalog` opens the transactions, so it must not belong to one
    pub async fn load(
        catalog: dill::Catalog,
        entry: ClaimedTaskQueueEntry,
    ) -> Result<Self, InternalError> {
        let time_source = catalog.get_one().int_err()?;
        let state = Self::read(&catalog, &entry).await?;
        Ok(Self {
            catalog,
            time_source,
            entry,
            state,
        })
    }

    /// The task as [`Self::load`] or the last [`Self::save_conditions`] saw it
    pub fn state(&self) -> &TaskResourceState {
        &self.state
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
    ) -> Result<TaskContinuation, ClaimedTaskError> {
        self.state = self
            .redo_interrupted(|| async {
                transaction!(
                    |transitions: Arc<TaskQueueTransitions>| -> Result<_, TaskQueueTransitionError> {
                        let task = transitions.load_claimed(&self.entry).await?;
                        transitions.update_conditions(&task, patch).await
                    }
                )
            })
            .await?;

        Ok(if Self::is_cancellation_requested(&self.state) {
            TaskContinuation::CancellationRequested
        } else {
            TaskContinuation::Continue
        })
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
                        task_id = %self.entry.entry().task_id,
                        error = ?error,
                        error_msg = %error,
                        "Task could not be checked for cancellation, retrying later"
                    );
                }
            }
        }
    }

    /// Records the outcome, ends the claim and requests the deletion of the
    /// task, in one transaction with `commit`, the worker's own changes.
    /// `commit` gets the transaction's catalog, and runs again when the
    /// transaction is redone. `on_cancellation` decides what happens when
    /// cancellation was requested, up to the moment the transaction commits
    pub async fn finish<F, Fut>(
        &self,
        outcome: odf::metadata::tasks::TaskOutcome,
        on_cancellation: OnCancellation,
        commit: F,
    ) -> Result<(), ClaimedTaskError>
    where
        F: Fn(dill::Catalog) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(), InternalError>> + Send,
    {
        self.redo_interrupted(|| async {
            transaction!(|transaction_catalog,
                          transitions: Arc<TaskQueueTransitions>|
             -> Result<_, TaskQueueTransitionError> {
                let task = transitions.load_claimed(&self.entry).await?;
                let outcome = match on_cancellation {
                    OnCancellation::Cancel if Self::is_cancellation_requested(&task) => {
                        Self::cancelled()
                    }
                    OnCancellation::Cancel | OnCancellation::Finish => {
                        commit(transaction_catalog.clone()).await?;
                        outcome.clone()
                    }
                };
                let now = self.time_source.now();
                transitions
                    .finish(&task, self.attempt_id(), outcome, now)
                    .await
            })
        })
        .await
    }

    /// Finishes the task as cancelled
    pub async fn cancel(&self) -> Result<(), ClaimedTaskError> {
        self.finish(Self::cancelled(), OnCancellation::Finish, |_| async {
            Ok(())
        })
        .await
    }

    fn cancelled() -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::Cancelled(odf::metadata::tasks::TaskOutcomeCancelled {})
    }

    async fn read(
        catalog: &dill::Catalog,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<TaskResourceState, InternalError> {
        transaction!(
            #[catalog(catalog)]
            |transitions: Arc<TaskQueueTransitions>| -> Result<_, InternalError> {
                transitions.load(&entry.entry().task_id).await
            }
        )
    }

    fn is_cancellation_requested(state: &TaskResourceState) -> bool {
        state.headers().deletion_requested_at.is_some()
    }

    async fn redo_interrupted<T, F, Fut>(&self, write: F) -> Result<T, ClaimedTaskError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, TaskQueueTransitionError>>,
    {
        for _ in 0..Self::MAX_WRITE_ATTEMPTS {
            match write().await {
                Ok(written) => return Ok(written),
                Err(TaskQueueTransitionError::Interrupted) => {}
                Err(TaskQueueTransitionError::ClaimLost) => {
                    return Err(ClaimedTaskError::ClaimLost);
                }
                Err(TaskQueueTransitionError::Internal(err)) => return Err(err.into()),
            }
        }
        Err(InternalError::new(format!(
            "Task {} changed during each of {} attempts to write it",
            self.entry.entry().task_id,
            Self::MAX_WRITE_ATTEMPTS
        ))
        .into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What [`ClaimedTask::finish`] does when cancellation was requested
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnCancellation {
    /// The task ends as cancelled and keeps none of the worker's changes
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
    /// The worker stops and calls [`ClaimedTask::cancel`], or finishes normally
    /// when its changes can no longer be taken back
    CancellationRequested,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum ClaimedTaskError {
    /// The claim is no longer held: the worker stops at once, and returns
    /// `TaskExecutionEnd::Finished`
    #[error("Task claim lost")]
    ClaimLost,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
