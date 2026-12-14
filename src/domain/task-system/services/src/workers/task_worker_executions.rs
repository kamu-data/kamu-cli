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
use std::sync::LazyLock;

use background_agent_host::CancellationToken;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_task_system::{ClaimedTaskQueueEntry, TaskKind, WorkerId};
use tokio::sync::{Mutex, MutexGuard};
use tokio::task::JoinSet;

use crate::TaskExecutionEnding;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The executions of one run of a worker agent, in slots up to the kind's
/// concurrency. The tasks themselves outlive the run: when it ends early, by
/// an error, a panic or an abort, they are cancelled and aborted, and the next
/// run waits until they have ended
pub(crate) struct TaskWorkerExecutions<'a> {
    tasks: MutexGuard<'a, JoinSet<TaskExecutionEnded>>,
    free_slots: BTreeSet<usize>,
    concurrency: usize,
    cancel: CancellationToken,
}

impl<'a> TaskWorkerExecutions<'a> {
    pub async fn take(
        tasks: &'a Mutex<JoinSet<TaskExecutionEnded>>,
        concurrency: NonZeroUsize,
    ) -> Self {
        let mut tasks = tasks.lock().await;
        while tasks.join_next().await.is_some() {}

        let concurrency = concurrency.get();
        Self {
            tasks,
            free_slots: (0..concurrency).collect(),
            concurrency,
            cancel: CancellationToken::new(),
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

    /// Runs `execute` in the slot, with the cancellation token of the run
    pub fn spawn<F, Fut>(&mut self, slot: usize, entry: ClaimedTaskQueueEntry, execute: F)
    where
        F: FnOnce(ClaimedTaskQueueEntry, CancellationToken) -> Fut,
        Fut: Future<Output = TaskExecutionOutcome> + Send + 'static,
    {
        self.free_slots.remove(&slot);
        let execution = execute(entry.clone(), self.cancel.clone());
        self.tasks.spawn(async move {
            let outcome = execution.await;
            TaskExecutionEnded {
                entry,
                slot,
                outcome,
            }
        });
    }

    /// The next execution to end, its slot freed; `None` when none runs
    pub async fn join_next(&mut self) -> Option<Result<TaskExecutionEnded, InternalError>> {
        let ended = self.tasks.join_next().await?.int_err();
        if let Ok(ended) = &ended {
            self.free_slots.insert(ended.slot);
        }
        Some(ended)
    }

    /// Asks every execution to stop
    pub fn cancel(&self) {
        self.cancel.cancel();
    }
}

impl Drop for TaskWorkerExecutions<'_> {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.tasks.abort_all();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct TaskExecutionEnded {
    pub entry: ClaimedTaskQueueEntry,
    pub slot: usize,
    pub outcome: TaskExecutionOutcome,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) enum TaskExecutionOutcome {
    Finished,
    Cancelled,
    Errored(InternalError),
    Panicked(String),
}

impl TaskExecutionOutcome {
    pub fn ending(&self) -> TaskExecutionEnding {
        match self {
            Self::Finished => TaskExecutionEnding::Finished,
            Self::Cancelled => TaskExecutionEnding::ShutDown,
            Self::Errored(_) => TaskExecutionEnding::Errored,
            Self::Panicked(_) => TaskExecutionEnding::Panicked,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The worker of a slot: `{process}/{kind}/{slot}`, where `process` is
/// generated once per process. A label for logs and metrics, never compared
pub(crate) fn task_worker_id(task_kind: &TaskKind, slot: usize) -> WorkerId {
    static PROCESS: LazyLock<String> = LazyLock::new(|| {
        let mut process = uuid::Uuid::new_v4().simple().to_string();
        process.truncate(8);
        process
    });
    WorkerId::new(format!("{}/{task_kind}/{slot}", *PROCESS))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
