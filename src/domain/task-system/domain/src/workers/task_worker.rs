// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use background_agent_host::CancellationToken;
use internal_error::InternalError;

use crate::{ClaimedTaskQueueEntry, TaskExecutionEnd};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs the claimed entries of one task kind. Each worker gets an agent of its
/// own, which claims entries of [`Self::KIND`] and runs them concurrently
#[async_trait::async_trait]
pub trait TaskWorker: Send + Sync + 'static {
    /// The task kind the worker runs; a valid [`crate::TaskKind`]
    const KIND: &'static str;

    /// The name of the worker's agent, in logs and the agent host's metrics
    const AGENT_NAME: &'static str;

    /// Runs one claimed entry. Long work runs outside any transaction. On
    /// `cancel` the worker stops, giving the claim back with
    /// [`TaskExecutionEnd::Cancelled`]. An error or a panic is reported to the
    /// [`crate::TaskClaimLifecycle`], which decides what happens to the claim.
    ///
    /// The runtime ends an execution by aborting its future, and the next run
    /// of the agent waits only for that future. A worker therefore must not
    /// use `spawn_blocking` or detach any other work: the runtime does not
    /// track such work, so it outlives an abort of the future awaiting it, and
    /// would run next to the attempt that replaces it
    async fn execute(
        &self,
        entry: ClaimedTaskQueueEntry,
        cancel: CancellationToken,
    ) -> Result<TaskExecutionEnd, InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
