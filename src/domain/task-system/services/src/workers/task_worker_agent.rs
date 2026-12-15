// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use async_utils::panic_message;
use background_agent_host::{BackgroundAgent, CancellationToken};
use database_common::transaction;
use dill::{CatalogWeakRef, Singleton, component, interface, scope};
use futures::FutureExt as _;
use internal_error::{ErrorIntoInternal, InternalError};
use kamu_task_system::*;
use observability::tracing::root_span;
use time_source::SystemTimeSource;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tracing::Instrument as _;
use wakeup_listener::{WakeupListener, WakeupListenerConfig};

use crate::{
    ClaimedTask,
    ClaimedTaskError,
    TaskExecutionEnd,
    TaskExecutionEnded,
    TaskExecutionEnding,
    TaskExecutionOutcome,
    TaskQueueTransitionError,
    TaskQueueTransitions,
    TaskWorker,
    TaskWorkerExecutions,
    TaskWorkerMetrics,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Claims the queued tasks of one worker's kind and runs them, up to the
/// kind's concurrency. Register one per worker:
/// `b.add::<TaskWorkerAgent<MyWorker>>()`
pub struct TaskWorkerAgent<W: TaskWorker> {
    worker: Arc<W>,
    catalog: CatalogWeakRef,
    task_kind: TaskKind,
    config: Arc<TaskWorkersConfig>,
    wakeup_source: Arc<dyn TaskWorkerWakeupSource>,
    wakeup_config: Arc<WakeupListenerConfig>,
    metrics: Arc<TaskWorkerMetrics>,
    time_source: Arc<dyn SystemTimeSource>,
    executions: Mutex<JoinSet<TaskExecutionEnded>>,
}

#[component(pub)]
#[interface(dyn BackgroundAgent)]
#[interface(dyn TaskWorkerDescriptor)]
#[scope(Singleton)]
impl<W: TaskWorker> TaskWorkerAgent<W> {
    /// # Panics
    /// If `W::KIND` is not a valid task kind
    pub fn new(
        worker: Arc<W>,
        catalog: CatalogWeakRef,
        config: Arc<TaskWorkersConfig>,
        wakeup_source: Arc<dyn TaskWorkerWakeupSource>,
        wakeup_config: Arc<WakeupListenerConfig>,
        metrics: Arc<TaskWorkerMetrics>,
        time_source: Arc<dyn SystemTimeSource>,
    ) -> Self {
        let task_kind = TaskKind::try_new(W::KIND)
            .unwrap_or_else(|e| panic!("Worker {} has an invalid kind: {e}", W::AGENT_NAME));
        metrics.init(&task_kind);
        Self {
            worker,
            catalog,
            task_kind,
            config,
            wakeup_source,
            wakeup_config,
            metrics,
            time_source,
            executions: Mutex::new(JoinSet::new()),
        }
    }

    /// Gives back every claim of the kind: no execution holds one once the
    /// executions of earlier runs have ended
    async fn release_abandoned_claims(&self) -> Result<(), InternalError> {
        let claimed = transaction!(|queue: Arc<dyn TaskQueueRepository>| {
            queue.list_claimed(&self.task_kind).await?
        });

        for entry in claimed {
            let entry = ClaimedTaskQueueEntry::try_from(entry)?;
            tracing::info!(
                task_id = %entry.entry().task_id,
                worker_id = %entry.claim().worker_id,
                "Releasing an abandoned task claim"
            );
            let task =
                ClaimedTask::load(self.catalog.upgrade(), self.time_source.clone(), entry).await?;
            let released = task
                .reschedule_after_crash(
                    "The execution was cut off before it ended",
                    self.config.max_reschedule_attempts,
                )
                .await;
            Self::unless_claim_ended(&task, released)?;
            self.metrics
                .on_ended(&self.task_kind, TaskExecutionEnding::Abandoned);
        }
        Ok(())
    }

    /// Claims and starts tasks while a slot is free and the queue has a
    /// candidate that is not skipped. An entry refused, lost to another claimer
    /// or whose task failed to start is added to `skipped`, so that it does not
    /// hold back the others. A failed claim leaves no claim behind, so it stops
    /// claiming until the next wakeup rather than failing the run. A shutdown
    /// stops it before the next claim
    async fn claim_while_free(
        &self,
        executions: &mut TaskWorkerExecutions<'_>,
        skipped: &mut Vec<i64>,
        shutdown: &CancellationToken,
    ) {
        while !shutdown.is_cancelled()
            && let Some(slot) = executions.next_free_slot()
        {
            let worker_id = WorkerId::of_slot(&self.task_kind, slot);
            let task = match self.claim_next(&worker_id, skipped).await {
                Ok(Some(task)) => task,
                Ok(None) => return,
                Err(ClaimNextError::Skipped { sequence }) => {
                    skipped.push(sequence);
                    continue;
                }
                Err(ClaimNextError::StartFailed { sequence, error }) => {
                    self.on_loop_error(&error, "Task start failed, skipped until the next wakeup");
                    skipped.push(sequence);
                    continue;
                }
                Err(ClaimNextError::Interrupted) => continue,
                Err(ClaimNextError::Internal(e)) => {
                    self.on_loop_error(&e, "Task claim failed, retrying at the next wakeup");
                    return;
                }
            };

            tracing::debug!(task_id = %task.id(), %worker_id, "Claimed a task");
            self.metrics.on_claim(&self.task_kind);
            self.start(executions, slot, task);
        }
    }

    /// One claim in a transaction of its own, which also records the task as
    /// running
    async fn claim_next(
        &self,
        worker_id: &WorkerId,
        skipped: &[i64],
    ) -> Result<Option<ClaimedTask>, ClaimNextError> {
        let now = self.time_source.now();
        let claimed = transaction!(|queue: Arc<dyn TaskQueueRepository>,
                                    transitions: Arc<TaskQueueTransitions>|
         -> Result<_, ClaimNextError> {
            let Some(entry) = queue
                .claim(&self.task_kind, worker_id, now, skipped)
                .await?
            else {
                return Ok(None);
            };
            let entry = ClaimedTaskQueueEntry::try_from(entry)?;
            let sequence = entry.entry().sequence;

            let started = match transitions.start(&entry, now).await {
                Ok(started) => started,
                Err(TaskQueueTransitionError::Interrupted) => {
                    return Err(ClaimNextError::Interrupted);
                }
                Err(
                    error @ (TaskQueueTransitionError::ClaimLost
                    | TaskQueueTransitionError::Internal(_)),
                ) => {
                    let error = error.int_err();
                    return Err(ClaimNextError::StartFailed { sequence, error });
                }
            };
            let Some(state) = started else {
                tracing::info!(
                    task_id = %entry.entry().task_id,
                    "Task is being deleted, its claim is refused"
                );
                return Err(ClaimNextError::Skipped { sequence });
            };
            Ok(Some((entry, state)))
        })?;
        Ok(claimed.map(|(entry, state)| {
            ClaimedTask::new(
                self.catalog.upgrade(),
                self.time_source.clone(),
                entry,
                state,
            )
        }))
    }

    fn start(&self, executions: &mut TaskWorkerExecutions<'_>, slot: usize, mut task: ClaimedTask) {
        let worker = self.worker.clone();
        let span = root_span!(
            "TaskWorkerAgent::execute",
            task_kind = %self.task_kind,
            task_id = %task.id(),
        );
        executions.spawn(slot, move |shutdown| {
            async move {
                let outcome = match AssertUnwindSafe(worker.execute(&mut task, shutdown))
                    .catch_unwind()
                    .await
                {
                    // The task of a lost claim is no longer this execution's
                    Ok(Ok(TaskExecutionEnd::Finished) | Err(ClaimedTaskError::ClaimLost)) => {
                        TaskExecutionOutcome::Finished
                    }
                    Ok(Ok(TaskExecutionEnd::ShutDown)) => TaskExecutionOutcome::ShutDown,
                    Ok(Err(ClaimedTaskError::Internal(e))) => TaskExecutionOutcome::Errored(e),
                    Err(payload) => TaskExecutionOutcome::Panicked(panic_message(payload.as_ref())),
                };
                (task, outcome)
            }
            .instrument(span)
        });
        self.metrics
            .set_running(&self.task_kind, executions.running());
    }

    /// Ends the claim of an execution that did not end it itself. An error here
    /// ends the run and every execution with it
    async fn on_ended(
        &self,
        executions: &TaskWorkerExecutions<'_>,
        ended: TaskExecutionEnded,
    ) -> Result<(), InternalError> {
        let TaskExecutionEnded { task, outcome, .. } = ended;
        self.metrics
            .set_running(&self.task_kind, executions.running());
        self.metrics.on_ended(&self.task_kind, outcome.ending());

        let task_id = task.id();
        let claim_ended = match outcome {
            TaskExecutionOutcome::Finished => return Ok(()),
            TaskExecutionOutcome::ShutDown => {
                tracing::info!(%task_id, "Task execution stopped on a shutdown");
                task.release_on_shutdown().await
            }
            TaskExecutionOutcome::Errored(error) => {
                tracing::error!(
                    %task_id,
                    error = ?error,
                    error_msg = %error,
                    "Task execution failed"
                );
                task.fail(&error).await
            }
            TaskExecutionOutcome::Panicked(message) => {
                // Only in the log, as the details of an error: not for the
                // readers of the task, and of any length
                tracing::error!(%task_id, panic = %message, "Task execution panicked");
                task.reschedule_after_crash(
                    "The execution panicked",
                    self.config.max_reschedule_attempts,
                )
                .await
            }
        };
        Self::unless_claim_ended(&task, claim_ended)
    }

    /// An execution may end its claim itself and then panic or return an
    /// error: what it recorded stands
    fn unless_claim_ended(
        task: &ClaimedTask,
        result: Result<(), ClaimedTaskError>,
    ) -> Result<(), InternalError> {
        match result {
            Ok(()) => Ok(()),
            Err(ClaimedTaskError::ClaimLost) => {
                tracing::warn!(
                    task_id = %task.id(),
                    "Task execution had already ended its claim"
                );
                Ok(())
            }
            Err(ClaimedTaskError::Internal(err)) => Err(err),
        }
    }

    async fn wait_wake(&self, wakeup_listener: &dyn WakeupListener) -> Result<(), InternalError> {
        let hint = wakeup_listener
            .wait_wake(
                self.wakeup_config.max_listening_timeout,
                self.wakeup_config.min_debounce_interval,
            )
            .await?;
        tracing::debug!(?hint, "Task worker agent woke up");
        Ok(())
    }

    /// Reads the kind's queue for the metrics; a failed read keeps the last
    /// values until the next one
    async fn refresh_queue_metrics(&self) {
        let stats = match self.read_queue_stats().await {
            Ok(stats) => stats,
            Err(e) => {
                self.on_loop_error(&e, "Task queue statistics could not be read");
                return;
            }
        };
        let stats = stats.iter().find(|stats| stats.task_kind == self.task_kind);
        self.metrics
            .on_queue_stats(&self.task_kind, stats, self.time_source.now());
    }

    async fn read_queue_stats(&self) -> Result<Vec<TaskKindQueueStats>, InternalError> {
        Ok(transaction!(|queue: Arc<dyn TaskQueueRepository>| {
            queue.stats().await?
        }))
    }

    fn on_loop_error(&self, error: &InternalError, message: &'static str) {
        tracing::warn!(error = ?error, error_msg = %error, "{message}");
        self.metrics.on_loop_error(&self.task_kind);
    }
}

impl<W: TaskWorker> TaskWorkerDescriptor for TaskWorkerAgent<W> {
    fn task_kind(&self) -> &TaskKind {
        &self.task_kind
    }
}

#[async_trait::async_trait]
impl<W: TaskWorker> BackgroundAgent for TaskWorkerAgent<W> {
    fn agent_name(&self) -> &'static str {
        W::AGENT_NAME
    }

    async fn run(&self, shutdown: CancellationToken) -> Result<(), InternalError> {
        let concurrency = self.config.concurrency_of(&self.task_kind);
        let mut executions = TaskWorkerExecutions::take(&self.executions, concurrency).await;
        self.metrics.set_running(&self.task_kind, 0);
        self.release_abandoned_claims().await?;
        self.refresh_queue_metrics().await;

        let wakeup_listener = self
            .wakeup_source
            .new_wakeup_listener(&self.task_kind, W::AGENT_NAME);
        // Entries that could not be claimed, until the next wakeup
        let mut skipped = Vec::new();
        // One wait outlives the executions ending meanwhile: restarting it on
        // each would push its timeout back and could drop a signal mid-debounce.
        // It runs with every slot busy too, keeping the heartbeat and the queue
        // metrics going
        let mut wait = Box::pin(self.wait_wake(wakeup_listener.as_ref()));

        while !shutdown.is_cancelled() {
            self.claim_while_free(&mut executions, &mut skipped, &shutdown)
                .await;
            wakeup_listener.heartbeat();

            // The wait goes before the executions: it is ready only on a signal
            // or its timeout, so it cannot starve them, while executions that
            // keep ending could starve it
            tokio::select! {
                biased;

                () = shutdown.cancelled() => {}
                woke = &mut wait => {
                    woke?;
                    wait.set(self.wait_wake(wakeup_listener.as_ref()));
                    skipped.clear();
                    self.refresh_queue_metrics().await;
                }
                Some(ended) = executions.join_next() => {
                    self.on_ended(&executions, ended?).await?;
                }
            }
        }
        drop(wait);

        executions.request_shutdown();
        while let Some(ended) = executions.join_next().await {
            self.on_ended(&executions, ended?).await?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
enum ClaimNextError {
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
