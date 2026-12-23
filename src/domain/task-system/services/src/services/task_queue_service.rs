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
    ResourceVersion,
};
use kamu_task_system::{
    ClaimTaskError,
    ClaimToken,
    ClaimedTaskQueueEntry,
    CompleteTaskError,
    ConcurrencyKey,
    EnqueueTaskError,
    NewTaskQueueEntry,
    RemoveTaskError,
    RequeueTaskError,
    TaskExecutionIdentity,
    TaskKind,
    TaskLifecycleConditions,
    TaskQueueRepository,
    TaskResource,
    TaskResourceReconcileError,
    TaskResourceState,
    VerifyClaimError,
    WorkerId,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The way of a task from its admission to its outcome: the only writer of its
/// queue entry and of its lifecycle conditions. A change of the entry and the
/// status change that records it are made together, in the caller's transaction.
/// Each takes the task as that transaction read it, and is interrupted when it
/// has changed since.
///
/// A queue entry that others can see is always changed before its task: a claim
/// can only lock them in that order, and the opposite one could deadlock with
/// it
pub struct TaskQueueService {
    task_queue_repository: Arc<dyn TaskQueueRepository>,
    lifecycle_service: Arc<dyn ResourceLifecycleService<TaskResource>>,
    event_store: Arc<dyn EventStore<TaskResourceState>>,
}

#[dill::component(pub)]
impl TaskQueueService {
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

    /// Queues the task to run under `identity`, behind the tasks of
    /// `concurrency_key`: `Queued`, its queue time and its execution identity
    /// are recorded with the entry
    pub async fn enqueue(
        &self,
        task: &TaskResourceState,
        identity: TaskExecutionIdentity,
        concurrency_key: Option<ConcurrencyKey>,
        now: DateTime<Utc>,
    ) -> Result<TaskResourceState, TaskQueueError> {
        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let queued = self
            .update_conditions(task, &conditions.queued(identity, now))
            .await?;

        let entry = NewTaskQueueEntry {
            task_id: *task.id(),
            task_kind: task.spec().task_kind(),
            concurrency_key,
        };
        self.task_queue_repository.enqueue(entry, now).await?;
        Ok(queued)
    }

    /// Records that the task is not admitted, with the reason as its failure, and
    /// requests its deletion. Its reconciliation must have been started
    pub async fn reject(
        &self,
        task: &TaskResourceState,
        reason: &TaskResourceReconcileError,
        now: DateTime<Utc>,
    ) -> Result<(), TaskQueueError> {
        // Recorded first: a failure is not recorded for a task being deleted
        let failed = self
            .lifecycle_service
            .fail_reconciliation(task.id(), ResourceVersion::from(task.headers()), reason)
            .await?;

        let outcome =
            odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
                message: reason.to_string(),
                recoverable: false,
                error: reason.to_task_error()?,
            });
        self.record_outcome(&failed, outcome, now).await
    }

    /// Records a task no worker runs as cancelled, its deletion requested. A
    /// queued one is taken out of the queue, which interrupts the change when a
    /// worker claimed it meanwhile
    pub async fn cancel(
        &self,
        task: &TaskResourceState,
        now: DateTime<Utc>,
    ) -> Result<TaskResourceState, TaskQueueError> {
        use odf::metadata::tasks::TaskStatus as S;

        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        match conditions.status {
            S::Pending => {}
            S::Queued => self.task_queue_repository.remove(task.id()).await?,
            S::Running | S::Finished => {
                return Err(InternalError::new(format!(
                    "Task {} is past the queue and cannot be cancelled there",
                    task.id()
                ))
                .into());
            }
        }

        let patch = conditions.cancelled(now, task.headers().deletion_requested_at);
        self.update_conditions(task, &patch).await
    }

    /// Claims the next entry of the kind that is not skipped and records its
    /// task as running. `None` when the queue has no such entry. Any error
    /// leaves the claim half made, so the transaction is to be rolled back
    pub async fn claim_next(
        &self,
        task_kind: &TaskKind,
        worker_id: &WorkerId,
        skipped_sequences: &[i64],
        now: DateTime<Utc>,
    ) -> Result<Option<(ClaimedTaskQueueEntry, TaskResourceState)>, ClaimNextError> {
        let Some(entry) = self
            .task_queue_repository
            .claim(task_kind, worker_id, now, skipped_sequences)
            .await?
        else {
            return Ok(None);
        };
        let entry = ClaimedTaskQueueEntry::try_from(entry)?;
        let sequence = entry.entry().sequence;

        match self.start(&entry, now).await {
            Ok(Some(task)) => Ok(Some((entry, task))),
            Ok(None) => {
                tracing::info!(
                    task_id = %entry.entry().task_id,
                    "Task is being deleted, its claim is refused"
                );
                Err(ClaimNextError::Skipped { sequence })
            }
            Err(TaskQueueError::Interrupted) => Err(ClaimNextError::Interrupted),
            Err(error @ (TaskQueueError::ClaimLost | TaskQueueError::Internal(_))) => {
                Err(ClaimNextError::StartFailed {
                    sequence,
                    error: error.int_err(),
                })
            }
        }
    }

    /// Reads the task of a claim, for a change made by its holder. The claim
    /// stays held until the transaction ends, so an execution that lost it
    /// changes nothing
    pub async fn load_claimed(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<TaskResourceState, TaskQueueError> {
        let claim_token = &entry.claim().claim_token;
        if !self.task_queue_repository.verify_claim(claim_token).await? {
            return Err(TaskQueueError::ClaimLost);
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

    /// The second step of [`Self::claim_next`]: records the task of the new
    /// claim as running. `None` when its deletion was requested: the claim is
    /// to be rolled back, as the task controller cancels the task
    async fn start(
        &self,
        entry: &ClaimedTaskQueueEntry,
        now: DateTime<Utc>,
    ) -> Result<Option<TaskResourceState>, TaskQueueError> {
        let task = self.load(&entry.entry().task_id).await?;
        if task.headers().deletion_requested_at.is_some() {
            return Ok(None);
        }
        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let started = self
            .update_conditions(&task, &conditions.running(now))
            .await?;
        Ok(Some(started))
    }

    /// Gives the claim back: the task is queued again, in its place.
    /// `count_attempt` as in [`TaskQueueRepository::requeue`]
    pub async fn requeue(
        &self,
        task: &TaskResourceState,
        claim_token: &ClaimToken,
        count_attempt: bool,
    ) -> Result<TaskResourceState, TaskQueueError> {
        self.task_queue_repository
            .requeue(claim_token, count_attempt)
            .await?;

        self.update_conditions(task, &TaskLifecycleConditions::requeued())
            .await
    }

    /// Ends the claim with the outcome of the task and requests the deletion
    /// of the task, which the task controller completes
    pub async fn finish(
        &self,
        task: &TaskResourceState,
        claim_token: &ClaimToken,
        outcome: odf::metadata::tasks::TaskOutcome,
        now: DateTime<Utc>,
    ) -> Result<(), TaskQueueError> {
        self.task_queue_repository.complete(claim_token).await?;
        self.record_outcome(task, outcome, now).await
    }

    async fn record_outcome(
        &self,
        task: &TaskResourceState,
        outcome: odf::metadata::tasks::TaskOutcome,
        now: DateTime<Utc>,
    ) -> Result<(), TaskQueueError> {
        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let patch = conditions.finished(outcome, now, task.headers().deletion_requested_at);
        self.update_conditions(task, &patch).await?;

        self.lifecycle_service
            .request_deletion(&[*task.id()])
            .await?;
        Ok(())
    }

    /// A status change alone, for a task whose queue entry stays as it is
    pub async fn update_conditions(
        &self,
        task: &TaskResourceState,
        patch: &ResourceConditionsPatch,
    ) -> Result<TaskResourceState, TaskQueueError> {
        Ok(self
            .lifecycle_service
            .update_conditions(task.id(), task.headers().status_generation, patch)
            .await?)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TaskQueueError {
    /// Another writer changed the task or its queue entry since the caller
    /// read it, or on SQLite anything in the database: the transaction is to
    /// be rolled back and the step redone
    #[error("Task changed concurrently")]
    Interrupted,

    /// The execution no longer holds its claim, and may change nothing more
    #[error("Task claim lost")]
    ClaimLost,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl From<EnqueueTaskError> for TaskQueueError {
    fn from(err: EnqueueTaskError) -> Self {
        use EnqueueTaskError as E;
        match err {
            // Queued by another run of the same step
            E::AlreadyQueued(_) => Self::Interrupted,
            E::Internal(err) => Self::Internal(err),
        }
    }
}

impl From<RemoveTaskError> for TaskQueueError {
    fn from(err: RemoveTaskError) -> Self {
        use RemoveTaskError as E;
        match err {
            // A worker claimed the entry, or finished it, meanwhile
            E::NotWaiting(_) => Self::Interrupted,
            E::Internal(err) => Self::Internal(err),
        }
    }
}

impl From<RequeueTaskError> for TaskQueueError {
    fn from(err: RequeueTaskError) -> Self {
        use RequeueTaskError as E;
        match err {
            E::ClaimNotHeld(_) => Self::ClaimLost,
            E::Internal(err) => Self::Internal(err),
        }
    }
}

impl From<CompleteTaskError> for TaskQueueError {
    fn from(err: CompleteTaskError) -> Self {
        use CompleteTaskError as E;
        match err {
            E::ClaimNotHeld(_) => Self::ClaimLost,
            E::Internal(err) => Self::Internal(err),
        }
    }
}

impl From<ResourceLifecycleTransitionError<TaskResource>> for TaskQueueError {
    fn from(err: ResourceLifecycleTransitionError<TaskResource>) -> Self {
        use ResourceLifecycleTransitionError as E;
        match err {
            E::ConcurrentModification(_) => Self::Interrupted,
            err @ (E::LoadFailed(_) | E::Lifecycle(_) | E::Internal(_)) => {
                Self::Internal(err.int_err())
            }
        }
    }
}

impl From<ResourceConditionUpdateError<TaskResource>> for TaskQueueError {
    fn from(err: ResourceConditionUpdateError<TaskResource>) -> Self {
        use ResourceConditionUpdateError as E;
        match err {
            E::ConcurrentModification(_) => Self::Interrupted,
            err @ (E::InvalidPatch(_)
            | E::Rejected(_)
            | E::LoadFailed(_)
            | E::Lifecycle(_)
            | E::Internal(_)) => Self::Internal(err.int_err()),
        }
    }
}

impl From<VerifyClaimError> for TaskQueueError {
    fn from(err: VerifyClaimError) -> Self {
        use VerifyClaimError as E;
        match err {
            E::ConcurrentWrite => Self::Interrupted,
            E::Internal(err) => Self::Internal(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why the queue gave no claim
#[derive(thiserror::Error, Debug)]
pub enum ClaimNextError {
    /// The entry was refused or claimed by another claimer; skip it
    #[error("Task queue entry {sequence} skipped")]
    Skipped { sequence: i64 },

    /// The task of the claimed entry could not be recorded as running; skip it
    #[error("Start of task queue entry {sequence} failed")]
    StartFailed {
        sequence: i64,
        #[source]
        error: InternalError,
    },

    /// Another writer changed the task during the claim; claim again
    #[error("Task changed concurrently")]
    Interrupted,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl From<ClaimTaskError> for ClaimNextError {
    fn from(e: ClaimTaskError) -> Self {
        match e {
            ClaimTaskError::LostRace(e) => Self::Skipped {
                sequence: e.sequence,
            },
            ClaimTaskError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
