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
use internal_error::{InternalError, ResultIntoInternal};
use kamu_task_system::*;
use observability::tracing::root_span;
use time_source::SystemTimeSource;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tracing::Instrument as _;
use wakeup_listener::{WakeupListener, WakeupListenerConfig};

use crate::{
    ClaimNextError,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskExecutionParentCatalog,
    TaskExecutionResult,
    TaskExecutionSlots,
    TaskQueueService,
    TaskWorker,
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
    executions: Mutex<JoinSet<(usize, TaskExecution, TaskExecutionResult)>>,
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
            let execution =
                TaskExecution::load(self.catalog.upgrade(), self.time_source.clone(), entry)
                    .await?;
            let result = TaskExecutionResult::Abandoned;
            self.end_claim(&execution, &result).await?;
            self.metrics.on_ended(&self.task_kind, &result);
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
        slots: &mut TaskExecutionSlots<'_>,
        skipped: &mut Vec<i64>,
        shutdown: &CancellationToken,
    ) {
        while !shutdown.is_cancelled()
            && let Some(slot) = slots.next_free_slot()
        {
            let worker_id = WorkerId::of_slot(&self.task_kind, slot);
            let execution = match self.claim_next(&worker_id, skipped).await {
                Ok(Some(execution)) => execution,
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

            tracing::debug!(task_id = %execution.id(), %worker_id, "Claimed a task");
            self.metrics.on_claim(&self.task_kind);
            self.start(slots, slot, execution);
        }
    }

    /// One claim in a transaction of its own, rolled back when it is refused
    async fn claim_next(
        &self,
        worker_id: &WorkerId,
        skipped: &[i64],
    ) -> Result<Option<TaskExecution>, ClaimNextError> {
        let now = self.time_source.now();
        let claimed = transaction!(
            |task_queue_service: Arc<TaskQueueService>| -> Result<_, ClaimNextError> {
                let Some((entry, state)) = task_queue_service
                    .claim_next(&self.task_kind, worker_id, skipped, now)
                    .await?
                else {
                    return Ok(None);
                };
                let work_catalog =
                    self.work_catalog(&state)
                        .map_err(|error| ClaimNextError::StartFailed {
                            sequence: entry.entry().sequence,
                            error,
                        })?;
                Ok(Some((entry, state, work_catalog)))
            }
        )?;
        Ok(claimed.map(|(entry, state, work_catalog)| {
            TaskExecution::new(
                self.catalog.upgrade(),
                work_catalog,
                self.time_source.clone(),
                entry,
                state,
            )
        }))
    }

    fn work_catalog(&self, task: &TaskResourceState) -> Result<dill::Catalog, InternalError> {
        self.catalog
            .upgrade()
            .get_one::<TaskExecutionParentCatalog>()
            .int_err()?
            .execution_catalog(task, self.config.execution_identity, self.metrics.clone())
    }

    fn start(&self, slots: &mut TaskExecutionSlots<'_>, slot: usize, mut execution: TaskExecution) {
        let worker = self.worker.clone();
        let span = root_span!(
            "TaskWorkerAgent::execute",
            task_kind = %self.task_kind,
            task_id = %execution.id(),
        );
        slots.spawn(slot, move |shutdown| {
            async move {
                let result = match AssertUnwindSafe(worker.execute(&mut execution, shutdown))
                    .catch_unwind()
                    .await
                {
                    // The task of a lost claim is no longer this execution's
                    Ok(Ok(TaskExecutionEnd::Finished) | Err(TaskExecutionError::ClaimLost)) => {
                        TaskExecutionResult::Finished
                    }
                    Ok(Ok(TaskExecutionEnd::ShutDown)) => TaskExecutionResult::ShutDown,
                    Ok(Err(TaskExecutionError::Internal(e))) => TaskExecutionResult::Errored(e),
                    Err(payload) => TaskExecutionResult::Panicked(panic_message(payload.as_ref())),
                };
                (execution, result)
            }
            .instrument(span)
        });
        self.metrics.set_running(&self.task_kind, slots.running());
    }

    /// Records the end of an execution, and ends its claim. An error here ends
    /// the run and every execution with it
    async fn on_ended(
        &self,
        slots: &TaskExecutionSlots<'_>,
        execution: &TaskExecution,
        result: &TaskExecutionResult,
    ) -> Result<(), InternalError> {
        self.metrics.set_running(&self.task_kind, slots.running());
        self.metrics.on_ended(&self.task_kind, result);
        self.end_claim(execution, result).await
    }

    /// Ends the claim of an execution that did not end it itself
    async fn end_claim(
        &self,
        execution: &TaskExecution,
        result: &TaskExecutionResult,
    ) -> Result<(), InternalError> {
        let task_id = execution.id();
        let claim_ended = match result {
            TaskExecutionResult::Finished => return Ok(()),
            TaskExecutionResult::ShutDown => {
                tracing::info!(%task_id, "Task execution stopped on a shutdown");
                execution.release_on_shutdown().await
            }
            TaskExecutionResult::Errored(error) => {
                tracing::error!(
                    %task_id,
                    error = ?error,
                    error_msg = %error,
                    "Task execution failed"
                );
                execution.fail(error).await
            }
            TaskExecutionResult::Panicked(message) => {
                // Only in the log, as the details of an error: not for the
                // readers of the task, and of any length
                tracing::error!(%task_id, panic = %message, "Task execution panicked");
                execution
                    .reschedule_after_crash(
                        "The execution panicked",
                        self.config.max_reschedule_attempts,
                    )
                    .await
            }
            TaskExecutionResult::Abandoned => {
                execution
                    .reschedule_after_crash(
                        "The execution was cut off before it ended",
                        self.config.max_reschedule_attempts,
                    )
                    .await
            }
        };
        Self::unless_claim_ended(execution, claim_ended)
    }

    /// An execution may end its claim itself and then panic or return an
    /// error: what it recorded stands
    fn unless_claim_ended(
        execution: &TaskExecution,
        result: Result<(), TaskExecutionError>,
    ) -> Result<(), InternalError> {
        match result {
            Ok(()) => Ok(()),
            Err(TaskExecutionError::ClaimLost) => {
                tracing::warn!(
                    task_id = %execution.id(),
                    "Task execution had already ended its claim"
                );
                Ok(())
            }
            Err(TaskExecutionError::Internal(err)) => Err(err),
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
        let mut slots = TaskExecutionSlots::take(&self.executions, concurrency).await;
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
            self.claim_while_free(&mut slots, &mut skipped, &shutdown)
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
                Some(ended) = slots.join_next() => {
                    let (execution, result) = ended?;
                    self.on_ended(&slots, &execution, &result).await?;
                }
            }
        }
        drop(wait);

        slots.request_shutdown();
        while let Some(ended) = slots.join_next().await {
            let (execution, result) = ended?;
            self.on_ended(&slots, &execution, &result).await?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
