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
    HousekeepingConfig,
    HousekeepingMetrics,
};
use chrono::Utc;
use database_common::testing::in_committed_transaction;
use kamu_resources::DeclarativeResourceState;
use kamu_task_system::*;
use kamu_task_system_services::testing::{
    BaseTaskServiceHarness,
    BaseTaskServiceHarnessOpts,
    ClaimChange,
    ScriptedTaskQueueRepository,
    TaskQueueScript,
};
use kamu_task_system_services::{TaskWorkerAgent, TaskWorkerMetrics};
use retry_backoff::{RetryBackoff, RetryBackoffType};
use serde_json::json;
use uuid::Uuid;
use wakeup_listener::WakeupListenerConfig;

use super::{
    FakeDatasetKind,
    ProbeKind,
    RunningAgent,
    ScriptedTaskKind,
    ScriptedTaskWorker,
    WorkerCommand,
    WorkerScript,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Worker agents of the `Probe` and `FakeDataset` kinds over the in-memory
/// queue, with scripted workers and a scripted queue
#[oop::extend(BaseTaskServiceHarness, base)]
pub struct TaskWorkerAgentHarness {
    base: BaseTaskServiceHarness,
    wakeup_config: Arc<WakeupListenerConfig>,
    script: Arc<WorkerScript>,
    queue_script: Arc<TaskQueueScript>,
}

impl TaskWorkerAgentHarness {
    /// The fallback timeout is long, so that only a wakeup signal leads to
    /// an early claim
    pub async fn new(concurrency: usize) -> Self {
        Self::with_listening_timeout(concurrency, Duration::from_hours(1)).await
    }

    pub async fn with_listening_timeout(
        concurrency: usize,
        max_listening_timeout: Duration,
    ) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            register_task_queue: |b| {
                b.add_value(TaskQueueScript::default());
                b.add::<ScriptedTaskQueueRepository>();
            },
            // Only to have their kinds admitted: the agents that run are built
            // by the harness, with a wakeup configuration of their own
            register_workers: Some(|b| {
                b.add_value(WorkerScript::default());
                b.add::<ScriptedTaskWorker<ProbeKind>>();
                b.add::<ScriptedTaskWorker<FakeDatasetKind>>();
                b.add::<TaskWorkerAgent<ScriptedTaskWorker<ProbeKind>>>();
                b.add::<TaskWorkerAgent<ScriptedTaskWorker<FakeDatasetKind>>>();
            }),
            workers_config: TaskWorkersConfig {
                default_concurrency: concurrency.try_into().unwrap(),
                ..TaskWorkersConfig::default()
            },
            transactional: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        Self {
            wakeup_config: Arc::new(WakeupListenerConfig {
                min_debounce_interval: Duration::from_millis(1),
                max_listening_timeout,
            }),
            script: base.catalog().get_one().unwrap(),
            queue_script: base.catalog().get_one().unwrap(),
            base,
        }
    }

    pub fn script(&self) -> &WorkerScript {
        &self.script
    }

    pub fn queue_script(&self) -> &TaskQueueScript {
        &self.queue_script
    }

    pub fn claim_changes(&self) -> Vec<ClaimChange> {
        self.queue_script.changes()
    }

    fn agent<K: ScriptedTaskKind>(&self) -> TaskWorkerAgent<ScriptedTaskWorker<K>> {
        let catalog = self.catalog();
        TaskWorkerAgent::new(
            catalog.get_one().unwrap(),
            catalog.weak_ref(),
            catalog.get_one().unwrap(),
            catalog.get_one().unwrap(),
            self.wakeup_config.clone(),
            catalog.get_one().unwrap(),
            catalog.get_one().unwrap(),
        )
    }

    /// Runs `agent` until stopped. The same agent may be run again
    pub fn start_agent(
        &self,
        agent: &Arc<TaskWorkerAgent<ScriptedTaskWorker<ProbeKind>>>,
    ) -> RunningAgent {
        let agent = agent.clone();
        RunningAgent::spawn(move |shutdown| async move { agent.run(shutdown).await })
    }

    pub fn probe_agent(&self) -> Arc<TaskWorkerAgent<ScriptedTaskWorker<ProbeKind>>> {
        Arc::new(self.agent::<ProbeKind>())
    }

    /// Runs the agents of both kinds under the agent host until stopped
    pub fn start_host(&self) -> RunningAgent {
        let host = BackgroundAgentHost::new(
            vec![
                self.probe_agent(),
                Arc::new(self.agent::<FakeDatasetKind>()),
            ],
            Vec::new(),
            Arc::new(HousekeepingConfig::default()),
            Arc::new(HousekeepingMetrics::new()),
            Arc::new(BackgroundAgentHostConfig {
                restart_backoff: RetryBackoff {
                    backoff_type: RetryBackoffType::Fixed,
                    min_delay: Duration::from_millis(10),
                    max_delay: Some(Duration::from_millis(10)),
                },
                shutdown_timeout: Duration::from_secs(5),
            }),
            Arc::new(BackgroundAgentHostMetrics::new()),
            self.catalog().get_one().unwrap(),
        );
        RunningAgent::spawn(move |shutdown| async move { host.run(shutdown).await })
    }

    /// Applies a probe and has it admitted into the queue
    pub async fn enqueue_probe(&self) -> odf::ResourceID {
        let probe = self.apply_probe_as_admin().await;
        self.settle().await;
        *probe.id()
    }

    /// Applies a task of a dataset of its own and has it admitted into the
    /// queue
    pub async fn enqueue_dataset_task(&self) -> odf::ResourceID {
        self.add_dataset("alice", "foo").await;
        let dataset_task = self
            .apply_task_as_admin(BaseTaskServiceHarness::fake_dataset_spec(
                "Dataset:alice/foo",
                json!({}),
            ))
            .await;
        self.settle().await;
        *dataset_task.id()
    }

    /// A `Probe` entry whose task cannot be loaded, so it never starts
    pub async fn enqueue_probe_without_task(&self) -> odf::ResourceID {
        let entry = NewTaskQueueEntry {
            task_id: odf::ResourceID::new(Uuid::new_v4()),
            task_kind: TaskKind::try_new(ProbeKind::KIND).unwrap(),
            concurrency_key: None,
        };
        let task_id = entry.task_id;
        self.in_queue_transaction(|queue| async move {
            queue.enqueue(entry, Utc::now()).await.unwrap();
        })
        .await;
        task_id
    }

    /// The entries of claimed probes
    pub async fn claimed_probes(&self) -> Vec<TaskQueueEntry> {
        self.in_queue_transaction(|queue| async move {
            let task_kind = TaskKind::try_new(ProbeKind::KIND).unwrap();
            queue.list_claimed(&task_kind).await.unwrap()
        })
        .await
    }

    /// Entries still in the queue, of every kind
    pub async fn queued_entries(&self) -> u64 {
        self.in_queue_transaction(|queue| async move {
            let stats = queue.stats().await.unwrap();
            stats.iter().map(|stats| stats.queued + stats.claimed).sum()
        })
        .await
    }

    /// Runs `f` on the queue in a transaction of its own, which commits
    async fn in_queue_transaction<F, Fut, R>(&self, f: F) -> R
    where
        F: FnOnce(Arc<dyn TaskQueueRepository>) -> Fut,
        Fut: Future<Output = R>,
    {
        in_committed_transaction(self.catalog(), |catalog| async move {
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

    pub async fn wait_claim_change(&self, change: ClaimChange) {
        self.wait_until(&format!("{change:?}"), || {
            self.claim_changes().contains(&change)
        })
        .await;
    }

    pub fn ended_total(&self, task_kind: &str, outcome: &str) -> u64 {
        self.catalog()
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
    /// running dataset task: the host restarts only the probe agent, whose
    /// restart gives the aborted execution's claim back and claims again
    pub async fn check_host_restarts_failed_agent(&self, failure: AgentFailure) {
        let dataset_task = self.enqueue_dataset_task().await;
        let running_probe = self.enqueue_probe().await;
        let host = self.start_host();
        self.wait_started(dataset_task, 1).await;
        self.wait_started(running_probe, 1).await;

        match failure {
            AgentFailure::EndingError => {
                let failing_probe = self.enqueue_probe().await;
                self.wait_started(failing_probe, 1).await;
                self.queue_script.fail_next_completion();
                self.command(failing_probe, WorkerCommand::Fail);
            }
            AgentFailure::ClaimPanic => {
                self.queue_script.panic_next_claim();
                self.enqueue_probe().await;
            }
        }

        self.wait_claim_change(ClaimChange::RequeuedAfterCrash(running_probe))
            .await;
        self.wait_started(running_probe, 2).await;
        assert_eq!(self.starts_of(dataset_task), 1);

        // The dataset task's execution outlived the probe agent's restart
        self.command(dataset_task, WorkerCommand::Finish);
        self.wait_claim_change(ClaimChange::Completed(dataset_task))
            .await;
        host.stop().await.unwrap();
    }

    /// The kind's queued entries, as its agent last read them
    pub fn queued_gauge(&self, task_kind: &str) -> i64 {
        self.catalog()
            .get_one::<TaskWorkerMetrics>()
            .unwrap()
            .queue_entries
            .with_label_values(&[task_kind, "queued"])
            .get()
    }

    pub fn loop_errors_total(&self, task_kind: &str) -> u64 {
        self.catalog()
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
    /// The claim of a failed execution cannot be ended, which ends the run
    EndingError,
    /// A claim panics, which ends the run
    ClaimPanic,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
