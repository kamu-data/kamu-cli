// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use internal_error::InternalError;

use crate::{
    ClaimToken,
    NewTaskQueueEntry,
    TaskKind,
    TaskKindQueueStats,
    TaskQueueEntry,
    WorkerId,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Admitted tasks waiting to run, and the claim of each running one. Every
/// method changes at most one entry and joins the caller's transaction.
/// Concurrency is optimistic: a compare-and-set or a unique index decides,
/// never a row lock
#[async_trait::async_trait]
pub trait TaskQueueRepository: Send + Sync {
    /// Adds an entry after every entry enqueued before it
    async fn enqueue(
        &self,
        entry: NewTaskQueueEntry,
        enqueued_at: DateTime<Utc>,
    ) -> Result<TaskQueueEntry, EnqueueTaskError>;

    /// Claims the next entry of the kind, first in, first out.
    /// Only the oldest entry of a concurrency key is a candidate, and only
    /// while no entry of its key is claimed. `None` when there is no
    /// candidate. Entries whose sequence is in `skipped_sequences` are not
    /// candidates, though they still hold back later entries of their key. A
    /// lost race leaves the transaction unusable on some backends: the caller
    /// ends it and tries again in a fresh one
    async fn claim(
        &self,
        task_kind: &TaskKind,
        worker_id: &WorkerId,
        claimed_at: DateTime<Utc>,
        skipped_sequences: &[i64],
    ) -> Result<Option<TaskQueueEntry>, ClaimTaskError>;

    /// Whether the claim is still held. A held claim stays held until the
    /// caller's transaction ends: a concurrent requeue or completion of it
    /// waits, or fails, so a write fenced by this check cannot outlive it.
    /// After a concurrent write the caller ends the transaction and tries
    /// again in a fresh one
    async fn verify_claim(&self, claim_token: &ClaimToken) -> Result<bool, VerifyClaimError>;

    /// Clears the claim: the entry is claimable again at once, in its place.
    /// `count_attempt` counts a reschedule attempt, for a crash or an
    /// abandoned claim but not for a graceful shutdown
    async fn requeue(
        &self,
        claim_token: &ClaimToken,
        count_attempt: bool,
    ) -> Result<TaskQueueEntry, RequeueTaskError>;

    /// Claimed entries of the kind, for its worker agent to requeue as
    /// abandoned when it starts
    async fn list_claimed(
        &self,
        task_kind: &TaskKind,
    ) -> Result<Vec<TaskQueueEntry>, InternalError>;

    /// Deletes the claimed entry: its task finished
    async fn complete(&self, claim_token: &ClaimToken) -> Result<(), CompleteTaskError>;

    /// Deletes an unclaimed entry: its task was cancelled while queued
    async fn remove(&self, task_id: &odf::ResourceID) -> Result<(), RemoveTaskError>;

    /// Per kind with entries, ordered by kind
    async fn stats(&self) -> Result<Vec<TaskKindQueueStats>, InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum EnqueueTaskError {
    #[error(transparent)]
    AlreadyQueued(#[from] TaskAlreadyQueuedError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
#[error("Task {task_id} is already queued")]
pub struct TaskAlreadyQueuedError {
    pub task_id: odf::ResourceID,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum ClaimTaskError {
    #[error(transparent)]
    LostRace(#[from] ClaimLostRaceError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Another worker claimed the candidate entry, or another entry of its
/// concurrency key, first
#[derive(thiserror::Error, Debug)]
#[error("Another worker claimed task {task_id} or its concurrency key first")]
pub struct ClaimLostRaceError {
    pub task_id: odf::ResourceID,
    pub sequence: i64,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum VerifyClaimError {
    /// The transaction can no longer write, as another one wrote to the
    /// database since it began. Says nothing about the claim
    #[error("Another transaction wrote to the database first")]
    ConcurrentWrite,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum RequeueTaskError {
    #[error(transparent)]
    ClaimNotHeld(#[from] ClaimNotHeldError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum CompleteTaskError {
    #[error(transparent)]
    ClaimNotHeld(#[from] ClaimNotHeldError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The claim ended, or never existed: the execution holding the token no
/// longer owns its task
#[derive(thiserror::Error, Debug)]
#[error("Claim {claim_token} is not held")]
pub struct ClaimNotHeldError {
    pub claim_token: ClaimToken,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum RemoveTaskError {
    #[error(transparent)]
    NotWaiting(#[from] TaskNotWaitingError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// No entry of the task waits in the queue: a worker claimed it, or it is gone
#[derive(thiserror::Error, Debug)]
#[error("Task {task_id} is not waiting in the queue")]
pub struct TaskNotWaitingError {
    pub task_id: odf::ResourceID,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
