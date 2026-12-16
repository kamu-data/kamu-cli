// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroUsize;

use background_agent_host::CancellationToken;
use internal_error::{InternalError, ResultIntoInternal};
use tokio::sync::{Mutex, MutexGuard};
use tokio::task::JoinSet;

use crate::{TaskExecution, TaskExecutionResult};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The executions of one run of a worker agent, in slots up to the kind's
/// concurrency. The tasks themselves outlive the run: when it ends early, by
/// an error, a panic or an abort, they are cancelled and aborted, and the next
/// run waits until they have ended
pub(crate) struct TaskExecutionSlots<'a> {
    /// Each returns its slot with the execution and how it ended
    tasks: MutexGuard<'a, JoinSet<(usize, TaskExecution, TaskExecutionResult)>>,
    free_slots: BTreeSet<usize>,
    concurrency: usize,
    shutdown: CancellationToken,
}

impl<'a> TaskExecutionSlots<'a> {
    pub async fn take(
        tasks: &'a Mutex<JoinSet<(usize, TaskExecution, TaskExecutionResult)>>,
        concurrency: NonZeroUsize,
    ) -> Self {
        let mut tasks = tasks.lock().await;
        while tasks.join_next().await.is_some() {}

        let concurrency = concurrency.get();
        Self {
            tasks,
            free_slots: (0..concurrency).collect(),
            concurrency,
            shutdown: CancellationToken::new(),
        }
    }

    pub fn running(&self) -> usize {
        self.concurrency - self.free_slots.len()
    }

    /// The lowest free slot, which [`Self::spawn`] takes until its execution
    /// ends
    pub fn next_free_slot(&self) -> Option<usize> {
        self.free_slots.first().copied()
    }

    /// Runs `execute` in the slot, with the shutdown token of the run
    pub fn spawn<F, Fut>(&mut self, slot: usize, execute: F)
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = (TaskExecution, TaskExecutionResult)> + Send + 'static,
    {
        self.free_slots.remove(&slot);
        let running = execute(self.shutdown.clone());
        self.tasks.spawn(async move {
            let (execution, result) = running.await;
            (slot, execution, result)
        });
    }

    /// The next execution to end, its slot freed; `None` when none runs
    pub async fn join_next(
        &mut self,
    ) -> Option<Result<(TaskExecution, TaskExecutionResult), InternalError>> {
        let joined = self.tasks.join_next().await?.int_err();
        Some(joined.map(|(slot, execution, result)| {
            self.free_slots.insert(slot);
            (execution, result)
        }))
    }

    /// Asks every execution to stop
    pub fn request_shutdown(&self) {
        self.shutdown.cancel();
    }
}

impl Drop for TaskExecutionSlots<'_> {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.tasks.abort_all();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
