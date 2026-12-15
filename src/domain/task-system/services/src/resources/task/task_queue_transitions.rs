// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use std::sync::Arc;

use chrono::{DateTime, Utc};
use event_sourcing::EventStore;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_resources::{
    DeclarativeResourceState,
    ResourceConditionUpdateError,
    ResourceConditionsPatch,
    ResourceID,
    ResourceLifecycleService,
    ResourceLifecycleTransitionError,
};
use kamu_task_system::{
    ClaimToken,
    ClaimedTaskQueueEntry,
    CompleteTaskError,
    EnqueueTaskError,
    NewTaskQueueEntry,
    RemoveTaskError,
    RequeueTaskError,
    TaskExecutionIdentity,
    TaskLifecycleConditions,
    TaskPriority,
    TaskQueueRepository,
    TaskResource,
    TaskResourceState,
};
use odf::metadata::tasks::TaskOutcome;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Changes of a task's queue entry, each made together with the status change
/// that records it, in the caller's transaction. Each takes the task as that
/// transaction read it, and is interrupted when it has changed since.
///
/// A queue entry that others can see is always changed before its task: a claim
/// can only lock them in that order, and the opposite one could deadlock with
/// it
pub struct TaskQueueTransitions {
    task_queue_repository: Arc<dyn TaskQueueRepository>,
    lifecycle_service: Arc<dyn ResourceLifecycleService<TaskResource>>,
    event_store: Arc<dyn EventStore<TaskResourceState>>,
}

#[dill::component(pub)]
impl TaskQueueTransitions {
    pub fn new(
        task_queue_repository: Arc<dyn TaskQueueRepository>,
        lifecycle_service: Arc<dyn ResourceLifecycleService<TaskResource>>,
        event_store: Arc<dyn EventStore<TaskResourceState>>,
    ) -> Self {
        Self {
            task_queue_repository,
            lifecycle_service,
            event_store,
        }
    }

    /// Queues the task to run under `identity`: `Queued`, its queue time and
    /// its execution identity are recorded with the entry
    pub async fn enqueue(
        &self,
        task: &TaskResourceState,
        identity: TaskExecutionIdentity,
        now: DateTime<Utc>,
    ) -> Result<TaskResourceState, TaskQueueTransitionError> {
        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let queued = self
            .update_conditions(task, &conditions.queued(identity, now))
            .await?;

        let spec = task.spec();
        let entry = NewTaskQueueEntry {
            task_id: *task.id(),
            task_kind: spec.task_kind(),
            concurrency_key: spec.concurrency_key(),
            priority: TaskPriority::default(),
        };
        match self.task_queue_repository.enqueue(entry, now).await {
            Ok(_) => Ok(queued),
            // Queued by another run of the same step
            Err(EnqueueTaskError::AlreadyQueued(_)) => Err(TaskQueueTransitionError::Interrupted),
            Err(EnqueueTaskError::Internal(err)) => Err(err.into()),
        }
    }

    /// Takes the task out of the queue before any worker claimed it, and
    /// records it as cancelled when its deletion was requested
    pub async fn cancel_queued(
        &self,
        task: &TaskResourceState,
        now: DateTime<Utc>,
    ) -> Result<TaskResourceState, TaskQueueTransitionError> {
        match self.task_queue_repository.remove(task.id()).await {
            Ok(()) => {}
            // A worker claimed the entry, or finished it, meanwhile
            Err(RemoveTaskError::Claimed(_) | RemoveTaskError::NotQueued(_)) => {
                return Err(TaskQueueTransitionError::Interrupted);
            }
            Err(RemoveTaskError::Internal(err)) => return Err(err.into()),
        }

        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let patch = conditions.cancelled(now, task.headers().deletion_requested_at);
        self.update_conditions(task, &patch).await
    }

    /// Reads the task of a claim for the changes below. The claim stays held
    /// until the transaction ends, so an execution that lost it changes
    /// nothing
    pub async fn load_claimed(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<TaskResourceState, TaskQueueTransitionError> {
        let claim_token = &entry.claim().claim_token;
        if !self.task_queue_repository.verify_claim(claim_token).await? {
            return Err(TaskQueueTransitionError::ClaimLost);
        }
        Ok(self.load(&entry.entry().task_id).await?)
    }

    /// Reads the task without looking at its queue entry
    pub async fn load(&self, id: &ResourceID) -> Result<TaskResourceState, InternalError> {
        let task = TaskResource::load(id, self.event_store.as_ref())
            .await
            .int_err()?;
        Ok(task.into())
    }

    /// Records the task, whose entry was claimed, as running
    pub async fn start(
        &self,
        task: &TaskResourceState,
        now: DateTime<Utc>,
    ) -> Result<TaskResourceState, TaskQueueTransitionError> {
        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        self.update_conditions(task, &conditions.running(now)).await
    }

    /// Gives the claim back: the task is queued again, in its place.
    /// `count_attempt` as in [`TaskQueueRepository::requeue`]
    pub async fn requeue(
        &self,
        task: &TaskResourceState,
        claim_token: &ClaimToken,
        count_attempt: bool,
    ) -> Result<TaskResourceState, TaskQueueTransitionError> {
        match self
            .task_queue_repository
            .requeue(claim_token, count_attempt)
            .await
        {
            Ok(_) => {}
            Err(RequeueTaskError::ClaimNotHeld(_)) => {
                return Err(TaskQueueTransitionError::ClaimLost);
            }
            Err(RequeueTaskError::Internal(err)) => return Err(err.into()),
        }

        self.update_conditions(task, &TaskLifecycleConditions::requeued())
            .await
    }

    /// Ends the claim with the outcome of the task and requests the deletion
    /// of the task, which the task controller completes
    pub async fn finish(
        &self,
        task: &TaskResourceState,
        claim_token: &ClaimToken,
        outcome: TaskOutcome,
        now: DateTime<Utc>,
    ) -> Result<(), TaskQueueTransitionError> {
        use ResourceLifecycleTransitionError as E;

        match self.task_queue_repository.complete(claim_token).await {
            Ok(()) => {}
            Err(CompleteTaskError::ClaimNotHeld(_)) => {
                return Err(TaskQueueTransitionError::ClaimLost);
            }
            Err(CompleteTaskError::Internal(err)) => return Err(err.into()),
        }

        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let patch = conditions.finished(outcome, now, task.headers().deletion_requested_at);
        self.update_conditions(task, &patch).await?;

        match self.lifecycle_service.request_deletion(&[*task.id()]).await {
            Ok(()) => Ok(()),
            Err(E::ConcurrentModification(_)) => Err(TaskQueueTransitionError::Interrupted),
            Err(err @ (E::LoadFailed(_) | E::Lifecycle(_) | E::Internal(_))) => {
                Err(err.int_err().into())
            }
        }
    }

    /// A status change alone, for a task whose queue entry stays as it is
    pub async fn update_conditions(
        &self,
        task: &TaskResourceState,
        patch: &ResourceConditionsPatch,
    ) -> Result<TaskResourceState, TaskQueueTransitionError> {
        use ResourceConditionUpdateError as E;

        match self
            .lifecycle_service
            .update_conditions(task.id(), task.headers().status_generation, patch)
            .await
        {
            Ok(state) => Ok(state),
            Err(E::ConcurrentModification(_)) => Err(TaskQueueTransitionError::Interrupted),
            Err(
                err @ (E::InvalidPatch(_)
                | E::Rejected(_)
                | E::LoadFailed(_)
                | E::Lifecycle(_)
                | E::Internal(_)),
            ) => Err(err.int_err().into()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TaskQueueTransitionError {
    /// Another writer changed the task or its queue entry since the caller
    /// read it: the transaction is to be rolled back and the step redone
    #[error("Task changed concurrently")]
    Interrupted,

    /// The execution no longer holds its claim, and may change nothing more
    #[error("Task claim lost")]
    ClaimLost,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
