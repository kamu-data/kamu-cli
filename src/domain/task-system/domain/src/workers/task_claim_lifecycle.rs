// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;

use crate::ClaimedTaskQueueEntry;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The integration of the worker runtime with the tasks behind the queue. The
/// runtime knows nothing of what a task is and only claims; every other change
/// to a claimed entry is made here. Each call runs in a transaction the runtime
/// opens for it, and the implementation is resolved from that transaction, so
/// its own writes commit with the call. An interrupted call is rolled back and
/// made again in a fresh transaction
#[async_trait::async_trait]
pub trait TaskClaimLifecycle: Send + Sync {
    /// In the transaction of the claim: a refused claim is rolled back, and
    /// the runtime skips the entry until the queue next wakes it
    async fn on_claim(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<TaskClaimDecision, TaskClaimLifecycleError>;

    /// The execution returned an error: an answer, not a crash
    async fn on_error(
        &self,
        entry: &ClaimedTaskQueueEntry,
        error: &InternalError,
    ) -> Result<(), TaskClaimLifecycleError>;

    /// The execution panicked
    async fn on_panic(
        &self,
        entry: &ClaimedTaskQueueEntry,
        panic_message: &str,
    ) -> Result<(), TaskClaimLifecycleError>;

    /// The execution stopped on a shutdown with its claim still held
    async fn on_shutdown(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<(), TaskClaimLifecycleError>;

    /// The claim was left by an execution that no longer runs: reported when
    /// the agent of its kind starts, before it claims anything
    async fn on_abandoned(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<(), TaskClaimLifecycleError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskClaimDecision {
    Accept,
    Refuse,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TaskClaimLifecycleError {
    /// Another writer changed the task during the call
    #[error("Task changed concurrently")]
    Interrupted,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
