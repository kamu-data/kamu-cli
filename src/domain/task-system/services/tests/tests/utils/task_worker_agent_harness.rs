// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use std::sync::Arc;
use std::time::Duration;

use background_agent_host::{
    BackgroundAgent,
    BackgroundAgentHost,
    BackgroundAgentHostConfig,
    BackgroundAgentHostMetrics,
    CancellationToken,
    HousekeepingConfig,
    HousekeepingMetrics,
};
use chrono::Utc;
use database_common::InMemoryTransactionManager;
use database_common::testing::in_committed_transaction;
use dill::{Catalog, CatalogBuilder};
use internal_error::InternalError;
use kamu_task_system::*;
use kamu_task_system_inmem::{InMemoryTaskQueueState, InMemoryTaskWorkerWakeupSource};
use kamu_task_system_services::{TaskWorkerAgent, TaskWorkerMetrics, TaskWorkerRegistry};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use retry_backoff::{RetryBackoff, RetryBackoffType};
use time_source::SystemTimeSourceDefault;
use tokio::task::JoinHandle;
use wakeup_listener::{WakeupListenerConfig, WakeupListenerMetrics};

use super::{
    ClaimFailure,
    ClaimRaces,
    HookFailure,
    LifecycleCall,
    LifecycleRecorder,
    ProbeKind,
    RacingTaskQueueRepository,
    RecordingTaskClaimLifecycle,
    ScriptedTaskKind,
    ScriptedTaskWorker,
    TransformKind,
    WorkerCommand,
    WorkerScript,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Worker agents of the `Probe` and `Transform` kinds over the in-memory
/// queue, with scripted workers and a recording lifecycle
pub struct TaskWorkerAgentHarness {
    catalog: Catalog,
    script: Arc<WorkerScript>,
    recorder: Arc<LifecycleRecorder>,
    races: Arc<ClaimRaces>,
}

impl TaskWorkerAgentHarness {
    /// The fallback timeout is long, so that only a wakeup signal leads to
    /// an early claim
    pub fn new(concurrency: usize) -> Self {
        Self::with_listening_timeout(concurrency, Duration::from_hours(1))
    }

    pub fn with_listening_timeout(concurrency: usize, max_listening_timeout: Duration) -> Self {
        let mut b = CatalogBuilder::new();
        b.add::<InMemoryTransactionManager>();
        b.add::<InMemoryWakeupHub>();
        b.add::<WakeupListenerMetrics>();
        b.add::<InMemoryTaskQueueState>();
        b.add::<InMemoryTaskWorkerWakeupSource>();
        b.add::<RacingTaskQueueRepository>();
        b.add_value(ClaimRaces::default());
        b.add::<SystemTimeSourceDefault>();
        b.add_value(WakeupListenerConfig {
            min_debounce_interval: Duration::from_millis(1),
            max_listening_timeout,
        });
        b.add_value(TaskWorkersConfig {
            default_concurrency: concurrency.try_into().unwrap(),
            ..TaskWorkersConfig::default()
        });
        b.add::<TaskWorkerMetrics>();
        b.add::<TaskWorkerRegistry>();
        b.add_value(WorkerScript::default());
        b.add_value(LifecycleRecorder::default());
        b.add::<RecordingTaskClaimLifecycle>();
        b.add::<ScriptedTaskWorker<ProbeKind>>();
        b.add::<ScriptedTaskWorker<TransformKind>>();
        b.add::<TaskWorkerAgent<ScriptedTaskWorker<ProbeKind>>>();
        b.add::<TaskWorkerAgent<ScriptedTaskWorker<TransformKind>>>();

        b.add::<BackgroundAgentHost>();
        b.add::<BackgroundAgentHostMetrics>();
        b.add::<HousekeepingMetrics>();
        b.add_value(HousekeepingConfig::default());
        b.add_value(BackgroundAgentHostConfig {
            restart_backoff: RetryBackoff {
                backoff_type: RetryBackoffType::Fixed,
                min_delay: Duration::from_millis(10),
                max_delay: Some(Duration::from_millis(10)),
            },
            shutdown_timeout: Duration::from_secs(5),
        });

        let catalog = b.build();
        Self {
            script: catalog.get_one().unwrap(),
            recorder: catalog.get_one().unwrap(),
            races: catalog.get_one().unwrap(),
            catalog,
        }
    }

    pub fn script(&self) -> &WorkerScript {
        &self.script
    }

    pub fn recorder(&self) -> &LifecycleRecorder {
        &self.recorder
    }

    pub fn registry(&self) -> Arc<TaskWorkerRegistry> {
        self.catalog.get_one().unwrap()
    }

    pub fn races(&self) -> &ClaimRaces {
        &self.races
    }

    pub fn calls(&self) -> Vec<LifecycleCall> {
        self.recorder.calls()
    }

    /// Runs the agent of the kind until stopped
    pub fn start_agent<K: ScriptedTaskKind>(&self) -> RunningAgent {
        let agent = self
            .catalog
            .get_one::<TaskWorkerAgent<ScriptedTaskWorker<K>>>()
            .unwrap();
        RunningAgent::spawn(move |shutdown| async move { agent.run(shutdown).await })
    }

    /// Runs every agent under the agent host until stopped
    pub fn start_host(&self) -> RunningAgent {
        let host = self.catalog.get_one::<BackgroundAgentHost>().unwrap();
        RunningAgent::spawn(move |shutdown| async move { host.run(shutdown).await })
    }

    pub async fn enqueue(&self, task_kind: &str, key: Option<&str>) -> odf::ResourceID {
        let entry = NewTaskQueueEntry {
            task_id: odf::ResourceID::new(uuid::Uuid::new_v4()),
            task_kind: TaskKind::try_new(task_kind).unwrap(),
            concurrency_key: key.map(ConcurrencyKey::new),
            priority: TaskPriority::default(),
        };
        let task_id = entry.task_id;
        Self::in_queue_transaction(&self.catalog, |queue| async move {
            queue.enqueue(entry, Utc::now()).await.unwrap();
        })
        .await;
        task_id
    }

    /// The tasks of the kind whose entries are claimed
    pub async fn claimed(&self, task_kind: &str) -> Vec<TaskQueueEntry> {
        let task_kind = TaskKind::try_new(task_kind).unwrap();
        Self::in_queue_transaction(&self.catalog, |queue| async move {
            queue.list_claimed(&task_kind).await.unwrap()
        })
        .await
    }

    /// Entries still in the queue, of every kind
    pub async fn queued_entries(&self) -> u64 {
        Self::in_queue_transaction(&self.catalog, |queue| async move {
            let stats = queue.stats().await.unwrap();
            stats.iter().map(|stats| stats.queued + stats.claimed).sum()
        })
        .await
    }

    /// Runs `f` on the queue in a transaction of its own, which commits
    pub async fn in_queue_transaction<F, Fut, R>(catalog: &Catalog, f: F) -> R
    where
        F: FnOnce(Arc<dyn TaskQueueRepository>) -> Fut,
        Fut: Future<Output = R>,
    {
        in_committed_transaction(catalog, |catalog| async move {
            f(catalog.get_one::<dyn TaskQueueRepository>().unwrap()).await
        })
        .await
    }

    pub async fn wait_executions_ended(&self) {
        self.wait_until("the executions to end", || self.script.running() == 0)
            .await;
    }

    pub fn command(&self, task_id: odf::ResourceID, command: WorkerCommand) {
        self.script.command(task_id, command);
    }

    pub fn fail_next_claim(&self, failure: ClaimFailure) {
        self.recorder.fail_next_claim(failure);
    }

    /// Executions of the task started so far
    pub fn starts_of(&self, task_id: odf::ResourceID) -> usize {
        self.script
            .started()
            .iter()
            .filter(|started| **started == task_id)
            .count()
    }

    /// Waits until the execution of the task has started `times` times
    pub async fn wait_started(&self, task_id: odf::ResourceID, times: usize) {
        self.wait_until(&format!("task {task_id} started {times} times"), || {
            self.starts_of(task_id) >= times
        })
        .await;
    }

    pub async fn wait_call(&self, call: &LifecycleCall) {
        self.wait_until(&format!("{call:?}"), || self.calls().contains(call))
            .await;
    }

    pub fn ended_total(&self, task_kind: &str, outcome: &str) -> u64 {
        self.catalog
            .get_one::<TaskWorkerMetrics>()
            .unwrap()
            .executions_ended_total
            .with_label_values(&[task_kind, outcome])
            .get()
    }

    /// Gives started agents time to find the queue empty and wait
    pub async fn let_agents_go_idle(&self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    /// A probe agent fails while one of its executions runs, next to a
    /// running transform: the host restarts only the probe agent, whose
    /// restart hands the aborted execution's claim back and claims again
    pub async fn check_host_restarts_failed_agent(&self, failure: AgentFailure) {
        let transform = self.enqueue("Transform", None).await;
        let running_probe = self.enqueue("Probe", None).await;
        let host = self.start_host();
        self.wait_started(transform, 1).await;
        self.wait_started(running_probe, 1).await;

        match failure {
            AgentFailure::HookError => {
                let failing_probe = self.enqueue("Probe", None).await;
                self.wait_started(failing_probe, 1).await;
                self.recorder.fail_next_hook(HookFailure::Error);
                self.command(failing_probe, WorkerCommand::Fail);
            }
            AgentFailure::ClaimPanic => {
                self.recorder.fail_next_claim(ClaimFailure::Panic);
                self.enqueue("Probe", None).await;
            }
        }

        self.wait_call(&LifecycleCall::Abandoned(running_probe))
            .await;
        self.wait_started(running_probe, 2).await;
        assert_eq!(self.starts_of(transform), 1);
        assert!(!self.calls().contains(&LifecycleCall::Abandoned(transform)));

        // The transform's execution outlived the probe agent's restart
        self.command(transform, WorkerCommand::Finish);
        host.stop().await.unwrap();
    }

    /// The kind's queued entries, as its agent last read them
    pub fn queued_gauge(&self, task_kind: &str) -> i64 {
        self.catalog
            .get_one::<TaskWorkerMetrics>()
            .unwrap()
            .queue_entries
            .with_label_values(&[task_kind, "queued"])
            .get()
    }

    pub fn loop_errors_total(&self, task_kind: &str) -> u64 {
        self.catalog
            .get_one::<TaskWorkerMetrics>()
            .unwrap()
            .loop_errors_total
            .with_label_values(&[task_kind])
            .get()
    }

    pub async fn wait_until(&self, what: &str, condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How the agent under the host fails
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentFailure {
    /// A hook returns an error, which ends the run
    HookError,
    /// A claim panics, which ends the run
    ClaimPanic,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An agent, or the agent host, running in a task of its own
pub struct RunningAgent {
    shutdown: CancellationToken,
    task: JoinHandle<Result<(), InternalError>>,
}

impl RunningAgent {
    pub fn spawn<F, Fut>(run: F) -> Self
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = Result<(), InternalError>> + Send + 'static,
    {
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run(shutdown.clone()));
        Self { shutdown, task }
    }

    /// Shuts the agent down and waits for its result
    pub async fn stop(self) -> Result<(), InternalError> {
        self.request_stop();
        self.task.await.unwrap()
    }

    /// Starts a shutdown without waiting for it
    pub fn request_stop(&self) {
        self.shutdown.cancel();
    }

    /// Waits for the agent to end on its own
    pub async fn join(self) -> Result<(), InternalError> {
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("the agent did not end")
            .unwrap()
    }

    /// Drops the run in the middle, as the agent host does after the
    /// shutdown bound
    pub async fn abort(self) {
        self.task.abort();
        assert!(self.task.await.unwrap_err().is_cancelled());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
