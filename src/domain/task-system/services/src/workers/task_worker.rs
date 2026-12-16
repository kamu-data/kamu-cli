// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use background_agent_host::CancellationToken;

use crate::{TaskExecution, TaskExecutionError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs the claimed tasks of one kind. Each worker gets an agent of its own,
/// which claims tasks of [`Self::KIND`] and runs them concurrently
#[async_trait::async_trait]
pub trait TaskWorker: Send + Sync + 'static {
    /// The task kind the worker runs; a valid [`kamu_task_system::TaskKind`]
    const KIND: &'static str;

    /// The name of the worker's agent, in logs and the agent host's metrics
    const AGENT_NAME: &'static str;

    /// Runs one claimed task, up to [`TaskExecution::finish`] or
    /// [`TaskExecution::cancel`]. Long work runs outside any transaction. On
    /// `shutdown` the worker stops and returns [`TaskExecutionEnd::ShutDown`]. A
    /// shutdown, an error or a panic leaves the claim for the agent to end.
    ///
    /// The agent ends an execution by aborting its future, and its next run
    /// waits only for that future. A worker therefore must not use
    /// `spawn_blocking` or detach any other work: the agent does not track such
    /// work, so it outlives an abort of the future awaiting it, and would run
    /// next to the attempt that replaces it
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How an execution that returned normally ended
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskExecutionEnd {
    /// The worker finished the task, or cancelled it
    Finished,

    /// The worker stopped on a shutdown with its claim still held
    ShutDown,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
