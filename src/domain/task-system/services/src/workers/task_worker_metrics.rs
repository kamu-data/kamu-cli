// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use dill::{Singleton, component, interface, scope};
use kamu_task_system::{TaskExecutionIdentityMode, TaskKind, TaskKindQueueStats};
use observability::metrics::MetricsProvider;
use strum::IntoEnumIterator as _;

use crate::{TaskExecutionResult, TaskExecutionResultKind};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskWorkerMetrics {
    pub executions_running: prometheus::IntGaugeVec,
    pub claims_total: prometheus::IntCounterVec,
    pub executions_ended_total: prometheus::IntCounterVec,
    pub queue_entries: prometheus::IntGaugeVec,
    pub queue_oldest_wait_seconds: prometheus::GaugeVec,
    pub loop_errors_total: prometheus::IntCounterVec,
    pub denials_total: prometheus::IntCounterVec,
}

#[component(pub)]
#[interface(dyn MetricsProvider)]
#[scope(Singleton)]
impl TaskWorkerMetrics {
    pub fn new() -> Self {
        use prometheus::*;

        Self {
            executions_running: IntGaugeVec::new(
                Opts::new(
                    "task_worker_executions_running",
                    "Executions a task worker agent runs now, by task kind",
                ),
                &["kind"],
            )
            .unwrap(),
            claims_total: IntCounterVec::new(
                Opts::new(
                    "task_worker_claims_total",
                    "Queue entries task worker agents claimed, by task kind",
                ),
                &["kind"],
            )
            .unwrap(),
            executions_ended_total: IntCounterVec::new(
                Opts::new(
                    "task_worker_executions_ended_total",
                    "Executions of task workers that ended, by task kind and outcome",
                ),
                &["kind", "outcome"],
            )
            .unwrap(),
            queue_entries: IntGaugeVec::new(
                Opts::new(
                    "task_queue_entries",
                    "Entries in the task queue, by task kind and state (queued or claimed), as \
                     the kind's agent last read them",
                ),
                &["kind", "state"],
            )
            .unwrap(),
            queue_oldest_wait_seconds: GaugeVec::new(
                Opts::new(
                    "task_queue_oldest_wait_seconds",
                    "How long the oldest unclaimed entry of a task kind has waited, as the kind's \
                     agent last read it; 0 when none waits",
                ),
                &["kind"],
            )
            .unwrap(),
            loop_errors_total: IntCounterVec::new(
                Opts::new(
                    "task_worker_loop_errors_total",
                    "Failed claims and queue reads of a task worker agent, by task kind; the \
                     agent retries at its next wakeup",
                ),
                &["kind"],
            )
            .unwrap(),
            denials_total: IntCounterVec::new(
                Opts::new(
                    "task_worker_denials_total",
                    "Operations denied to the identity of a task while it ran, by task kind and \
                     mode: whether the denial was enforced or only logged",
                ),
                &["kind", "mode"],
            )
            .unwrap(),
        }
    }

    /// Initializes labeled metrics so they show up in the output early
    pub(crate) fn init(&self, task_kind: &TaskKind) {
        let kind = task_kind.as_ref();
        self.executions_running.with_label_values(&[kind]);
        self.claims_total.with_label_values(&[kind]);
        self.loop_errors_total.with_label_values(&[kind]);
        for outcome in TaskExecutionResultKind::iter() {
            let outcome: &'static str = outcome.into();
            self.executions_ended_total
                .with_label_values(&[kind, outcome]);
        }
        for state in [QUEUED, CLAIMED] {
            self.queue_entries.with_label_values(&[kind, state]);
        }
        self.queue_oldest_wait_seconds.with_label_values(&[kind]);
        for mode in TaskExecutionIdentityMode::iter() {
            self.denials_total.with_label_values(&[kind, mode.into()]);
        }
    }

    pub(crate) fn set_running(&self, task_kind: &TaskKind, running: usize) {
        self.executions_running
            .with_label_values(&[task_kind.as_ref()])
            .set(i64::try_from(running).unwrap_or(i64::MAX));
    }

    pub(crate) fn on_claim(&self, task_kind: &TaskKind) {
        self.claims_total
            .with_label_values(&[task_kind.as_ref()])
            .inc();
    }

    pub(crate) fn on_loop_error(&self, task_kind: &TaskKind) {
        self.loop_errors_total
            .with_label_values(&[task_kind.as_ref()])
            .inc();
    }

    pub(crate) fn on_ended(&self, task_kind: &TaskKind, result: &TaskExecutionResult) {
        let outcome: &'static str = TaskExecutionResultKind::from(result).into();
        self.executions_ended_total
            .with_label_values(&[task_kind.as_ref(), outcome])
            .inc();
    }

    pub(crate) fn on_denied(&self, task_kind: &TaskKind, mode: TaskExecutionIdentityMode) {
        self.denials_total
            .with_label_values(&[task_kind.as_ref(), mode.into()])
            .inc();
    }

    /// Records the kind's queue from `stats`, all zero when it is absent
    pub(crate) fn on_queue_stats(
        &self,
        task_kind: &TaskKind,
        stats: Option<&TaskKindQueueStats>,
        now: DateTime<Utc>,
    ) {
        let kind = task_kind.as_ref();
        let (queued, claimed, oldest_queued_at) = stats.map_or((0, 0, None), |stats| {
            (stats.queued, stats.claimed, stats.oldest_queued_at)
        });
        for (state, count) in [(QUEUED, queued), (CLAIMED, claimed)] {
            self.queue_entries
                .with_label_values(&[kind, state])
                .set(i64::try_from(count).unwrap_or(i64::MAX));
        }
        let oldest_wait = oldest_queued_at.map_or(0.0, |oldest_queued_at| {
            (now - oldest_queued_at).as_seconds_f64().max(0.0)
        });
        self.queue_oldest_wait_seconds
            .with_label_values(&[kind])
            .set(oldest_wait);
    }
}

impl MetricsProvider for TaskWorkerMetrics {
    fn register(&self, reg: &prometheus::Registry) -> prometheus::Result<()> {
        reg.register(Box::new(self.executions_running.clone()))?;
        reg.register(Box::new(self.claims_total.clone()))?;
        reg.register(Box::new(self.executions_ended_total.clone()))?;
        reg.register(Box::new(self.queue_entries.clone()))?;
        reg.register(Box::new(self.queue_oldest_wait_seconds.clone()))?;
        reg.register(Box::new(self.loop_errors_total.clone()))?;
        reg.register(Box::new(self.denials_total.clone()))?;
        Ok(())
    }
}

const QUEUED: &str = "queued";
const CLAIMED: &str = "claimed";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
