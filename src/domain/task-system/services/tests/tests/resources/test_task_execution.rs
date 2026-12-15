// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use background_agent_host::{BackgroundAgent, CancellationToken};
use chrono::{DateTime, TimeDelta, Utc};
use database_common::testing::in_committed_transaction;
use dill::{CatalogBuilder, CatalogWeakRef};
use internal_error::InternalError;
use kamu_resources::{
    DeclarativeResourceState,
    ResourceConditionsPatch,
    ResourceID,
    ResourcePhase,
};
use kamu_task_system::{
    ClaimedTaskQueueEntry,
    ExecutionAttemptsExhausted,
    TaskClaimLifecycle,
    TaskErrorPayload,
    TaskExecutionEnd,
    TaskInternalError,
    TaskKind,
    TaskQueueRepository,
    TaskWorker,
    TaskWorkersConfig,
};
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use kamu_task_system_services::{
    ClaimedTask,
    ClaimedTaskError,
    OnCancellation,
    ProbeTaskWorker,
    TaskContinuation,
    TaskWorkerAgent,
    register_worker_dependencies,
};
use pretty_assertions::{assert_eq, assert_matches};
use serde_json::json;
use time_source::{FakeSystemTimeSource, SystemTimeSource};

use crate::tests::utils::RunningAgent;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_probe_runs_to_the_outcome_it_asks_for() {
    let harness = TaskExecutionHarness::with_probe_worker().await;
    let success = harness.apply(json!({})).await;
    let no_op = harness.apply(json!({"outcome": "NoOp"})).await;
    let failed = harness
        .apply(json!({"outcome": "Failed", "recoverable": true}))
        .await;

    let agent = harness.start_agent();
    for id in [success, no_op, failed] {
        harness.wait_finished(&id).await;
    }
    agent.stop().await.unwrap();
    harness.settle().await;

    assert_matches!(
        harness.outcome(&success).await,
        odf::metadata::tasks::TaskOutcome::Success(_)
    );
    assert_matches!(
        harness.outcome(&no_op).await,
        odf::metadata::tasks::TaskOutcome::NoOp(_)
    );
    assert_matches!(
        harness.outcome(&failed).await,
        odf::metadata::tasks::TaskOutcome::Failed(failed) if failed.recoverable
    );
    for id in [success, no_op, failed] {
        let task = harness.task(&id).await;
        assert_eq!(task.status().phase, ResourcePhase::Deleted);
        let timing = BaseTaskServiceHarness::lifecycle(&task).timing;
        assert!(timing.queued_at.is_some());
        assert!(timing.started_at.is_some());
        assert!(timing.finished_at.is_some());
        assert_eq!(timing.cancellation_requested_at, None);
    }
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_probe_waits_its_duration() {
    let harness = TaskExecutionHarness::with_probe_worker().await;
    let id = harness.apply(json!({"duration": "1h"})).await;
    let agent = harness.start_agent();
    harness
        .wait_status(&id, odf::metadata::tasks::TaskStatus::Running)
        .await;

    harness
        .advance_until_finished(&id, ClaimedTask::CANCELLATION_CHECK_INTERVAL * 60)
        .await;

    let timing = BaseTaskServiceHarness::lifecycle(&harness.task(&id).await).timing;
    assert!(timing.finished_at.unwrap() - timing.started_at.unwrap() >= TimeDelta::hours(1));
    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_running_probe_is_cancelled_by_its_deletion() {
    let harness = TaskExecutionHarness::with_probe_worker().await;
    let id = harness.apply(json!({"duration": "24h"})).await;
    let agent = harness.start_agent();
    harness
        .wait_status(&id, odf::metadata::tasks::TaskStatus::Running)
        .await;

    harness.request_deletion(&id).await;
    harness.settle().await;
    harness
        .advance_until_finished(&id, ClaimedTask::CANCELLATION_CHECK_INTERVAL * 60)
        .await;
    agent.stop().await.unwrap();
    harness.settle().await;

    harness.assert_cancelled(&id).await;
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_probe_ending_before_the_next_cancellation_check_is_cancelled() {
    let harness = TaskExecutionHarness::with_probe_worker().await;
    let id = harness.apply(json!({"duration": "2s"})).await;
    let agent = harness.start_agent();
    harness
        .wait_status(&id, odf::metadata::tasks::TaskStatus::Running)
        .await;

    harness.request_deletion(&id).await;
    // Short of the next check, however often the clock moves
    let step = ClaimedTask::CANCELLATION_CHECK_INTERVAL / 100;
    harness.advance_until_finished(&id, step).await;
    agent.stop().await.unwrap();
    harness.settle().await;

    harness.assert_cancelled(&id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_task_being_deleted_is_not_claimed() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    let deleted = harness.apply(json!({})).await;
    let next = harness.apply(json!({})).await;
    // The controller has not processed the request yet
    harness.request_deletion(&deleted).await;

    let agent = harness.start_agent();
    harness.script().push(Behavior::Finish);
    harness.wait_finished(&next).await;
    agent.stop().await.unwrap();

    assert_eq!(
        harness.status(&deleted).await,
        odf::metadata::tasks::TaskStatus::Queued
    );
    harness.settle().await;
    harness.assert_cancelled(&deleted).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_returned_error_fails_the_task() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    harness.script().push(Behavior::Fail);
    let id = harness.apply(json!({})).await;

    harness.run_until_finished(&id).await;

    harness
        .assert_failed(
            &id,
            &TaskInternalError {
                message: "Internal error".to_string(),
            },
        )
        .await;
    assert_eq!(harness.script().attempts().len(), 1);
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_panics_exhaust_the_attempts() {
    for max_reschedule_attempts in [0, 2] {
        let harness =
            TaskExecutionHarness::with_max_reschedule_attempts(max_reschedule_attempts).await;
        let attempts = max_reschedule_attempts + 1;
        for _ in 0..attempts {
            harness.script().push(Behavior::Panic);
        }
        let id = harness.apply(json!({})).await;

        harness.run_until_finished(&id).await;

        harness
            .assert_failed(
                &id,
                &ExecutionAttemptsExhausted {
                    attempts,
                    last_error: "The execution panicked: scripted panic".to_string(),
                },
            )
            .await;
        assert_eq!(
            harness.script().attempts().len(),
            usize::try_from(attempts).unwrap()
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_abandoned_attempts_are_retried_until_exhausted() {
    let harness = TaskExecutionHarness::with_max_reschedule_attempts(1).await;
    let id = harness.apply(json!({})).await;

    for attempt in 1..=2 {
        let agent = harness.start_agent();
        harness.wait_attempts(attempt).await;
        agent.abort().await;
    }
    harness.run_until_finished(&id).await;

    harness
        .assert_failed(
            &id,
            &ExecutionAttemptsExhausted {
                attempts: 2,
                last_error: "The execution was cut off before it ended".to_string(),
            },
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_retry_does_not_use_what_an_abandoned_attempt_staged() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    let id = harness.apply(json!({})).await;
    let agent = harness.start_agent();
    harness.wait_attempts(1).await;
    agent.abort().await;

    harness.script().push(Behavior::Finish);
    harness.run_until_finished(&id).await;

    let staged = harness.script().attempts();
    assert_eq!(staged.len(), 2);
    assert_ne!(staged[0].1, staged[1].1);
    assert_eq!(harness.script().committed(), [staged[1].1.clone()]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_shutdown_requeues_without_counting_an_attempt() {
    let harness = TaskExecutionHarness::with_max_reschedule_attempts(0).await;
    let id = harness.apply(json!({})).await;

    let agent = harness.start_agent();
    harness.wait_attempts(1).await;
    let started_at = harness.timing_started_at(&id).await;
    agent.stop().await.unwrap();
    assert_eq!(
        harness.status(&id).await,
        odf::metadata::tasks::TaskStatus::Queued
    );

    harness.advance(TimeDelta::minutes(1));
    harness.script().push(Behavior::Finish);
    harness.run_until_finished(&id).await;

    assert_matches!(
        harness.outcome(&id).await,
        odf::metadata::tasks::TaskOutcome::NoOp(_)
    );
    assert_eq!(harness.timing_started_at(&id).await, started_at);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_task_being_deleted_is_not_requeued() {
    for ending in [ClaimEnding::ShutDown, ClaimEnding::Abandoned] {
        let harness = TaskExecutionHarness::with_scripted_worker(1).await;
        let id = harness.apply(json!({})).await;
        let agent = harness.start_agent();
        harness.wait_attempts(1).await;
        harness.request_deletion(&id).await;

        match ending {
            ClaimEnding::ShutDown => agent.stop().await.unwrap(),
            ClaimEnding::Abandoned => {
                agent.abort().await;
                harness.run_until_finished(&id).await;
            }
        }
        harness.settle().await;

        harness.assert_cancelled(&id).await;
        assert_eq!(harness.script().attempts().len(), 1);
        assert!(harness.queue_is_empty().await);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_tasks_of_one_key_run_one_at_a_time_in_order() {
    let harness = TaskExecutionHarness::with_scripted_worker(3).await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(harness.apply(json!({"concurrencyKey": "k"})).await);
    }
    // The first one crashes once, and keeps its place
    harness.script().push(Behavior::Panic);
    for _ in 0..3 {
        harness.script().push(Behavior::Finish);
    }

    harness.run_until_finished(&ids[2]).await;

    let ran: Vec<_> = harness
        .script()
        .attempts()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(ran, [ids[0], ids[0], ids[1], ids[2]]);
    assert_eq!(harness.script().max_running(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_an_error_after_the_task_finished_changes_nothing() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    harness.script().push(Behavior::FinishThenPanic);
    harness.script().push(Behavior::FinishThenFail);
    harness.script().push(Behavior::Finish);
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(harness.apply(json!({})).await);
    }

    harness.run_until_finished(&ids[2]).await;

    for id in &ids {
        assert_matches!(
            harness.outcome(id).await,
            odf::metadata::tasks::TaskOutcome::NoOp(_)
        );
    }
    assert_eq!(harness.script().attempts().len(), 3);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_worker_that_lost_its_claim_writes_nothing() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    let id = harness.apply(json!({})).await;
    let mut stale = harness.claim_task(&id).await;
    harness.abandon_claim().await;
    let requeued = harness.task(&id).await;

    let commits = AtomicUsize::new(0);
    assert_matches!(
        stale.save_conditions(&TaskExecutionHarness::plan()).await,
        Err(ClaimedTaskError::ClaimLost)
    );
    assert_matches!(
        stale
            .finish(
                TaskExecutionHarness::no_op(),
                OnCancellation::Finish,
                |_| {
                    commits.fetch_add(1, Ordering::SeqCst);
                    async { Ok(()) }
                }
            )
            .await,
        Err(ClaimedTaskError::ClaimLost)
    );

    assert_eq!(commits.into_inner(), 0);
    let unchanged = harness.task(&id).await;
    assert_eq!(unchanged.headers(), requeued.headers());
    assert_eq!(unchanged.status(), requeued.status());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_write_reports_a_requested_cancellation() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    let id = harness.apply(json!({})).await;
    let mut task = harness.claim_task(&id).await;

    assert_eq!(
        task.save_conditions(&TaskExecutionHarness::plan())
            .await
            .unwrap(),
        TaskContinuation::Continue
    );
    harness.request_deletion(&id).await;
    assert_eq!(
        task.save_conditions(&TaskExecutionHarness::plan())
            .await
            .unwrap(),
        TaskContinuation::CancellationRequested
    );

    // Known already, so without waiting for a check
    task.cancellation_requested().await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_finish_interrupted_by_another_writer_is_redone() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    let id = harness.apply(json!({})).await;
    let task = harness.claim_task(&id).await;

    let commits = AtomicUsize::new(0);
    task.finish(
        TaskExecutionHarness::no_op(),
        OnCancellation::Finish,
        |_| async {
            // Another transaction changes the task while the first attempt runs
            if commits.fetch_add(1, Ordering::SeqCst) == 0 {
                harness.request_deletion(&id).await;
            }
            Ok(())
        },
    )
    .await
    .unwrap();

    assert_eq!(commits.into_inner(), 2);
    assert_matches!(
        harness.outcome(&id).await,
        odf::metadata::tasks::TaskOutcome::NoOp(_)
    );
    let task = harness.task(&id).await;
    assert_eq!(
        BaseTaskServiceHarness::lifecycle(&task)
            .timing
            .cancellation_requested_at,
        task.headers().deletion_requested_at
    );
    assert!(task.headers().deletion_requested_at.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_finish_gives_way_to_a_cancellation_requested_before_it() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    let id = harness.apply(json!({})).await;
    let task = harness.claim_task(&id).await;
    harness.request_deletion(&id).await;

    let commits = AtomicUsize::new(0);
    task.finish(
        TaskExecutionHarness::no_op(),
        OnCancellation::Cancel,
        |_| async {
            commits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
    )
    .await
    .unwrap();
    harness.settle().await;

    assert_eq!(commits.into_inner(), 0);
    harness.assert_cancelled(&id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_finish_gives_way_to_a_cancellation_interrupting_it() {
    let harness = TaskExecutionHarness::with_scripted_worker(1).await;
    let id = harness.apply(json!({})).await;
    let task = harness.claim_task(&id).await;

    let commits = AtomicUsize::new(0);
    task.finish(
        TaskExecutionHarness::no_op(),
        OnCancellation::Cancel,
        |_| async {
            commits.fetch_add(1, Ordering::SeqCst);
            harness.request_deletion(&id).await;
            Ok(())
        },
    )
    .await
    .unwrap();
    harness.settle().await;

    // Only the attempt that was rolled back
    assert_eq!(commits.into_inner(), 1);
    harness.assert_cancelled(&id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type StartAgent = fn(&dill::Catalog) -> RunningAgent;

#[oop::extend(BaseTaskServiceHarness, base)]
struct TaskExecutionHarness {
    base: BaseTaskServiceHarness,
    start_agent: StartAgent,
}

impl TaskExecutionHarness {
    /// Probes run by the worker of the node
    async fn with_probe_worker() -> Self {
        Self::new(
            register_worker_dependencies,
            TaskWorkersConfig::default(),
            Self::spawn_agent::<ProbeTaskWorker>,
        )
        .await
    }

    /// Probes run by [`ScriptedClaimedTaskWorker`]
    async fn with_scripted_worker(concurrency: usize) -> Self {
        Self::with_scripted_worker_and_config(TaskWorkersConfig {
            default_concurrency: concurrency.try_into().unwrap(),
            ..TaskWorkersConfig::default()
        })
        .await
    }

    /// [`Self::with_scripted_worker`] running one task at a time
    async fn with_max_reschedule_attempts(max_reschedule_attempts: u32) -> Self {
        Self::with_scripted_worker_and_config(TaskWorkersConfig {
            max_reschedule_attempts,
            ..TaskWorkersConfig::default()
        })
        .await
    }

    async fn with_scripted_worker_and_config(workers_config: TaskWorkersConfig) -> Self {
        Self::new(
            |b: &mut CatalogBuilder| {
                b.add_value(ExecutionScript::default());
                b.add::<ScriptedClaimedTaskWorker>();
                b.add::<TaskWorkerAgent<ScriptedClaimedTaskWorker>>();
            },
            workers_config,
            Self::spawn_agent::<ScriptedClaimedTaskWorker>,
        )
        .await
    }

    async fn new(
        register_workers: fn(&mut CatalogBuilder),
        workers_config: TaskWorkersConfig,
        start_agent: StartAgent,
    ) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            register_workers: Some(register_workers),
            workers_config,
            transactional: true,
            fake_time: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        Self { base, start_agent }
    }

    fn spawn_agent<W: TaskWorker>(catalog: &dill::Catalog) -> RunningAgent {
        let agent = catalog.get_one::<TaskWorkerAgent<W>>().unwrap();
        RunningAgent::spawn(move |shutdown| async move { agent.run(shutdown).await })
    }

    fn start_agent(&self) -> RunningAgent {
        (self.start_agent)(self.catalog())
    }

    /// Runs the agent until the task finishes, then shuts it down
    async fn run_until_finished(&self, id: &ResourceID) {
        let agent = self.start_agent();
        self.wait_finished(id).await;
        agent.stop().await.unwrap();
    }

    fn script(&self) -> Arc<ExecutionScript> {
        self.catalog().get_one().unwrap()
    }

    /// Applies a probe with the spec fields and has it admitted
    async fn apply(&self, fields: serde_json::Value) -> ResourceID {
        let task = self
            .apply_task_as_admin(BaseTaskServiceHarness::probe_spec(fields))
            .await;
        self.settle().await;
        *task.id()
    }

    async fn status(&self, id: &ResourceID) -> odf::metadata::tasks::TaskStatus {
        BaseTaskServiceHarness::lifecycle(&self.task(id).await).status
    }

    async fn outcome(&self, id: &ResourceID) -> odf::metadata::tasks::TaskOutcome {
        BaseTaskServiceHarness::lifecycle(&self.task(id).await)
            .outcome
            .unwrap()
    }

    async fn timing_started_at(&self, id: &ResourceID) -> DateTime<Utc> {
        BaseTaskServiceHarness::lifecycle(&self.task(id).await)
            .timing
            .started_at
            .unwrap()
    }

    async fn assert_failed<P>(&self, id: &ResourceID, expected: &P)
    where
        P: TaskErrorPayload + Debug + PartialEq,
    {
        let odf::metadata::tasks::TaskOutcome::Failed(failed) = self.outcome(id).await else {
            panic!("task {id} did not fail");
        };
        assert!(failed.recoverable);
        let error = P::from_task_error(&failed.error.unwrap()).unwrap().unwrap();
        assert_eq!(error, *expected);
    }

    fn advance(&self, duration: TimeDelta) {
        self.catalog()
            .get_one::<FakeSystemTimeSource>()
            .unwrap()
            .advance(duration);
    }

    /// Moves the clock in steps, as the worker starts each wait only after the
    /// one before it ended
    async fn advance_until_finished(&self, id: &ResourceID, step: TimeDelta) {
        self.wait_until("the task to finish", async || {
            self.advance(step);
            self.status(id).await == odf::metadata::tasks::TaskStatus::Finished
        })
        .await;
    }

    async fn wait_status(&self, id: &ResourceID, status: odf::metadata::tasks::TaskStatus) {
        self.wait_until(&format!("task {id} to be {status:?}"), async || {
            self.status(id).await == status
        })
        .await;
    }

    async fn wait_finished(&self, id: &ResourceID) {
        self.wait_status(id, odf::metadata::tasks::TaskStatus::Finished)
            .await;
    }

    async fn wait_attempts(&self, attempts: usize) {
        self.wait_until(&format!("{attempts} attempts"), async || {
            self.script().attempts().len() >= attempts
        })
        .await;
    }

    async fn wait_until(&self, what: &str, condition: impl AsyncFn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition().await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    /// Hands the one claim held to the hook of an agent's start
    async fn abandon_claim(&self) {
        in_committed_transaction(self.catalog(), |catalog| async move {
            let claimed = catalog
                .get_one::<dyn TaskQueueRepository>()
                .unwrap()
                .list_claimed(&TaskKind::try_new(ScriptedClaimedTaskWorker::KIND).unwrap())
                .await
                .unwrap();
            let [entry] = claimed.try_into().unwrap();
            let entry = ClaimedTaskQueueEntry::try_from(entry).unwrap();
            catalog
                .get_one::<dyn TaskClaimLifecycle>()
                .unwrap()
                .on_abandoned(&entry)
                .await
                .unwrap();
        })
        .await;
    }

    fn no_op() -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {})
    }

    /// A condition a worker saves while it runs
    fn plan() -> ResourceConditionsPatch {
        ResourceConditionsPatch::new().set(odf::metadata::tasks::TaskPlan {
            entries: [("kind".to_string(), json!("TestPlan"))].into(),
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

enum ClaimEnding {
    ShutDown,
    Abandoned,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Stages output under its attempt's identity, commits it when it finishes the
/// task, and ends as [`ExecutionScript`] says
#[dill::component(pub)]
struct ScriptedClaimedTaskWorker {
    catalog: CatalogWeakRef,
    time_source: Arc<dyn SystemTimeSource>,
    script: Arc<ExecutionScript>,
}

#[async_trait::async_trait]
impl TaskWorker for ScriptedClaimedTaskWorker {
    const KIND: &'static str = "Probe";
    const AGENT_NAME: &'static str = "test.ScriptedClaimedTaskWorker";

    async fn execute(
        &self,
        entry: ClaimedTaskQueueEntry,
        cancel: CancellationToken,
    ) -> Result<TaskExecutionEnd, InternalError> {
        let task =
            ClaimedTask::load(self.catalog.upgrade(), self.time_source.clone(), entry).await?;
        let staged = task.attempt_id().to_string();
        let _running = self.script.start(*task.state().id(), &staged);

        match self.script.next_behavior() {
            Behavior::Hang => {
                cancel.cancelled().await;
                return Ok(TaskExecutionEnd::Cancelled);
            }
            Behavior::Fail => return Err(InternalError::new("scripted failure")),
            Behavior::Panic => panic!("scripted panic"),
            behavior
            @ (Behavior::Finish | Behavior::FinishThenFail | Behavior::FinishThenPanic) => {
                task.finish(
                    TaskExecutionHarness::no_op(),
                    OnCancellation::Finish,
                    |_| async {
                        self.script.commit(&staged);
                        Ok(())
                    },
                )
                .await
                .unwrap();
                match behavior {
                    Behavior::FinishThenFail => Err(InternalError::new("scripted failure")),
                    Behavior::FinishThenPanic => panic!("scripted panic"),
                    Behavior::Finish | Behavior::Hang | Behavior::Fail | Behavior::Panic => {
                        Ok(TaskExecutionEnd::Finished)
                    }
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy)]
enum Behavior {
    /// Runs until a shutdown
    Hang,
    Finish,
    Fail,
    Panic,
    FinishThenFail,
    FinishThenPanic,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the executions do, in the order they start: [`Behavior::Hang`] once
/// the script ran out
#[derive(Default)]
struct ExecutionScript {
    behaviors: Mutex<VecDeque<Behavior>>,
    attempts: Mutex<Vec<(ResourceID, String)>>,
    committed: Mutex<Vec<String>>,
    running: AtomicUsize,
    max_running: AtomicUsize,
}

impl ExecutionScript {
    fn push(&self, behavior: Behavior) {
        self.behaviors.lock().unwrap().push_back(behavior);
    }

    fn next_behavior(&self) -> Behavior {
        self.behaviors
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Behavior::Hang)
    }

    fn start(&self, id: ResourceID, staged: &str) -> RunningAttempt<'_> {
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_running.fetch_max(running, Ordering::SeqCst);
        self.attempts.lock().unwrap().push((id, staged.to_string()));
        RunningAttempt { script: self }
    }

    fn commit(&self, staged: &str) {
        self.committed.lock().unwrap().push(staged.to_string());
    }

    /// Each attempt's task and the place it staged its output in
    fn attempts(&self) -> Vec<(ResourceID, String)> {
        self.attempts.lock().unwrap().clone()
    }

    fn committed(&self) -> Vec<String> {
        self.committed.lock().unwrap().clone()
    }

    fn max_running(&self) -> usize {
        self.max_running.load(Ordering::SeqCst)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct RunningAttempt<'a> {
    script: &'a ExecutionScript,
}

impl Drop for RunningAttempt<'_> {
    fn drop(&mut self) {
        self.script.running.fetch_sub(1, Ordering::SeqCst);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
