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
use internal_error::InternalError;
use kamu_resources_services::ResourceControllerStep;
use kamu_task_system::*;
use observability::tracing::root_span;
use time_source::SystemTimeSource;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tracing::Instrument as _;
use wakeup_listener::{WakeupListener, WakeupListenerConfig};

use crate::{
    TaskExecutionEnded,
    TaskExecutionEnding,
    TaskExecutionOutcome,
    TaskWorkerExecutions,
    TaskWorkerMetrics,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Claims the queue entries of one worker's kind and runs them, up to the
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

    /// Hands every claim of the kind to the integration as abandoned: no
    /// execution holds one once the executions of earlier runs have ended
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
            self.report_ending(&entry, &ClaimEnding::Abandoned).await?;
            self.metrics
                .on_ended(&self.task_kind, TaskExecutionEnding::Abandoned);
        }
        Ok(())
    }

    /// Claims and starts entries while a slot is free and the queue has a
    /// candidate that is not skipped. An entry refused, lost to another claimer
    /// or failed by the integration is added to `skipped`, so that it does not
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
            let entry = match self.claim_next(&worker_id, skipped).await {
                Ok(Some(entry)) => entry,
                Ok(None) => return,
                Err(ClaimNextError::Skipped { sequence }) => {
                    skipped.push(sequence);
                    continue;
                }
                Err(ClaimNextError::HookFailed { sequence, error }) => {
                    self.on_loop_error(&error, "Task claim failed, skipped until the next wakeup");
                    skipped.push(sequence);
                    continue;
                }
                Err(ClaimNextError::Interrupted) => continue,
                Err(ClaimNextError::Internal(e)) => {
                    self.on_loop_error(&e, "Task claim failed, retrying at the next wakeup");
                    return;
                }
            };

            tracing::debug!(
                task_id = %entry.entry().task_id,
                %worker_id,
                "Claimed a task queue entry"
            );
            self.metrics.on_claim(&self.task_kind);
            self.start(executions, slot, entry);
        }
    }

    /// One claim in a transaction of its own, together with the
    /// integration's decision on it
    async fn claim_next(
        &self,
        worker_id: &WorkerId,
        skipped: &[i64],
    ) -> Result<Option<ClaimedTaskQueueEntry>, ClaimNextError> {
        let claimed_at = self.time_source.now();
        transaction!(|queue: Arc<dyn TaskQueueRepository>,
                      lifecycle: Arc<dyn TaskClaimLifecycle>|
         -> Result<_, ClaimNextError> {
            let Some(entry) = queue
                .claim(&self.task_kind, worker_id, claimed_at, skipped)
                .await?
            else {
                return Ok(None);
            };
            let entry = ClaimedTaskQueueEntry::try_from(entry)?;
            let sequence = entry.entry().sequence;
            let decision = lifecycle.on_claim(&entry).await.map_err(|e| match e {
                TaskClaimLifecycleError::Interrupted => ClaimNextError::Interrupted,
                TaskClaimLifecycleError::Internal(error) => {
                    ClaimNextError::HookFailed { sequence, error }
                }
            })?;
            match decision {
                TaskClaimDecision::Accept => Ok(Some(entry)),
                TaskClaimDecision::Refuse => {
                    tracing::info!(task_id = %entry.entry().task_id, "Task claim refused");
                    Err(ClaimNextError::Skipped { sequence })
                }
            }
        })
    }

    fn start(
        &self,
        executions: &mut TaskWorkerExecutions<'_>,
        slot: usize,
        entry: ClaimedTaskQueueEntry,
    ) {
        let worker = self.worker.clone();
        let span = root_span!(
            "TaskWorkerAgent::execute",
            task_kind = %self.task_kind,
            task_id = %entry.entry().task_id,
        );
        executions.spawn(slot, entry, move |entry, cancel| {
            async move {
                match AssertUnwindSafe(worker.execute(entry, cancel))
                    .catch_unwind()
                    .await
                {
                    Ok(Ok(TaskExecutionEnd::Finished)) => TaskExecutionOutcome::Finished,
                    Ok(Ok(TaskExecutionEnd::Cancelled)) => TaskExecutionOutcome::Cancelled,
                    Ok(Err(e)) => TaskExecutionOutcome::Errored(e),
                    Err(payload) => TaskExecutionOutcome::Panicked(panic_message(payload.as_ref())),
                }
            }
            .instrument(span)
        });
        self.metrics
            .set_running(&self.task_kind, executions.running());
    }

    /// Reports how an execution ended to the integration, in a transaction of
    /// its own
    async fn on_ended(
        &self,
        executions: &TaskWorkerExecutions<'_>,
        ended: TaskExecutionEnded,
    ) -> Result<(), InternalError> {
        let TaskExecutionEnded { entry, outcome, .. } = ended;
        self.metrics
            .set_running(&self.task_kind, executions.running());
        self.metrics.on_ended(&self.task_kind, outcome.ending());

        let task_id = entry.entry().task_id;
        let ending = match outcome {
            TaskExecutionOutcome::Finished => return Ok(()),
            TaskExecutionOutcome::Cancelled => {
                tracing::info!(%task_id, "Task execution stopped on a shutdown");
                ClaimEnding::ShutDown
            }
            TaskExecutionOutcome::Errored(error) => {
                tracing::error!(
                    %task_id,
                    error = ?error,
                    error_msg = %error,
                    "Task execution failed"
                );
                ClaimEnding::Errored(error)
            }
            TaskExecutionOutcome::Panicked(message) => {
                tracing::error!(%task_id, panic = %message, "Task execution panicked");
                ClaimEnding::Panicked(message)
            }
        };
        self.report_ending(&entry, &ending).await
    }

    /// Calls the integration's hook for a claim still held, again in a fresh
    /// transaction when another writer interrupts it: an error here ends the
    /// run and every execution with it
    async fn report_ending(
        &self,
        entry: &ClaimedTaskQueueEntry,
        ending: &ClaimEnding,
    ) -> Result<(), InternalError> {
        ResourceControllerStep::run(&entry.entry().task_id, || async {
            let result = transaction!(
                |lifecycle: Arc<dyn TaskClaimLifecycle>| -> Result<(), TaskClaimLifecycleError> {
                    match ending {
                        ClaimEnding::Errored(error) => lifecycle.on_error(entry, error).await,
                        ClaimEnding::Panicked(message) => lifecycle.on_panic(entry, message).await,
                        ClaimEnding::ShutDown => lifecycle.on_shutdown(entry).await,
                        ClaimEnding::Abandoned => lifecycle.on_abandoned(entry).await,
                    }
                }
            );
            match result {
                Ok(()) => Ok(ResourceControllerStep::Done),
                Err(TaskClaimLifecycleError::Interrupted) => {
                    Ok(ResourceControllerStep::Interrupted)
                }
                Err(TaskClaimLifecycleError::Internal(err)) => Err(err),
            }
        })
        .await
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

        executions.cancel();
        while let Some(ended) = executions.join_next().await {
            self.on_ended(&executions, ended?).await?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How an execution ended with its claim still held
enum ClaimEnding {
    Errored(InternalError),
    Panicked(String),
    ShutDown,
    Abandoned,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
enum ClaimNextError {
    /// The entry was refused or claimed by another claimer; skip it
    #[error("Task queue entry {sequence} skipped")]
    Skipped { sequence: i64 },

    /// The integration failed on the claimed entry; skip it
    #[error("Claim of task queue entry {sequence} failed")]
    HookFailed {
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
