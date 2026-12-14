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
use internal_error::{ErrorIntoInternal, InternalError};
use kamu_resources::{
    DeclarativeResourceState,
    ResourceConditionUpdateError,
    ResourceConditionsPatch,
    ResourceLifecycleService,
};
use kamu_task_system::{
    EnqueueTaskError,
    NewTaskQueueEntry,
    RemoveTaskError,
    TaskExecutionIdentity,
    TaskLifecycleConditions,
    TaskPriority,
    TaskQueueRepository,
    TaskResource,
    TaskResourceState,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Changes of a task's queue entry, each made together with the status change
/// that records it, in the caller's transaction
pub struct TaskQueueTransitions {
    task_queue_repository: Arc<dyn TaskQueueRepository>,
    lifecycle_service: Arc<dyn ResourceLifecycleService<TaskResource>>,
}

#[dill::component(pub)]
impl TaskQueueTransitions {
    pub fn new(
        task_queue_repository: Arc<dyn TaskQueueRepository>,
        lifecycle_service: Arc<dyn ResourceLifecycleService<TaskResource>>,
    ) -> Self {
        Self {
            task_queue_repository,
            lifecycle_service,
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
        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let patch = conditions.cancelled(now, task.headers().deletion_requested_at);
        let cancelled = self.update_conditions(task, &patch).await?;

        match self.task_queue_repository.remove(task.id()).await {
            Ok(()) => Ok(cancelled),
            // A worker claimed the entry, or finished it, meanwhile
            Err(RemoveTaskError::Claimed(_) | RemoveTaskError::NotQueued(_)) => {
                Err(TaskQueueTransitionError::Interrupted)
            }
            Err(RemoveTaskError::Internal(err)) => Err(err.into()),
        }
    }

    async fn update_conditions(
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

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
