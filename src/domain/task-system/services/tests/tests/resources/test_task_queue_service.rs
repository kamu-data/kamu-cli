// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::future::ready;
use std::sync::Arc;

use chrono::Utc;
use database_common::testing::{in_committed_transaction, in_rolled_back_transaction};
use dill::Catalog;
use event_sourcing::{
    EventID,
    EventStore,
    EventStream,
    GetEventsOpts,
    Projection,
    SaveEventsError,
};
use futures::StreamExt as _;
use internal_error::InternalError;
use kamu_resources::{DeclarativeResourceState, ResourceID, ResourceLifecycleService};
use kamu_task_system::{TaskKind, TaskResource, TaskResourceState, WorkerId};
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use kamu_task_system_services::{ClaimNextError, TaskQueueError, TaskQueueService};
use pretty_assertions::{assert_eq, assert_matches};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The queue entry is changed before its task, the order a claim locks them in:
/// in a database the opposite one could deadlock with it
#[test_log::test(tokio::test)]
async fn test_a_cancellation_losing_the_entry_to_a_claim_has_not_touched_the_task() {
    let harness = TaskQueueServiceHarness::new().await;
    let task = harness.enqueue_probe().await;
    harness.claim_entry("Probe").await.unwrap();

    in_rolled_back_transaction(harness.catalog(), |catalog| async move {
        let cancelled = TaskQueueServiceHarness::service(&catalog)
            .cancel(&task, Utc::now())
            .await;

        assert_matches!(cancelled, Err(TaskQueueError::Interrupted));
        assert_eq!(
            TaskQueueServiceHarness::status_generation_in(&catalog, task.id()).await,
            task.headers().status_generation
        );
    })
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_claim_interrupted_by_a_status_write_succeeds_when_made_again() {
    let harness = TaskQueueServiceHarness::new().await;
    let task = harness.enqueue_probe().await;
    // Gives the writer that interrupts the claim a reconciliation to start
    harness.relabel_probe(&task).await;

    harness.claim_interrupted_by_a_status_write().await;

    harness.claim_task(task.id()).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseTaskServiceHarness, base)]
struct TaskQueueServiceHarness {
    base: BaseTaskServiceHarness,
}

impl TaskQueueServiceHarness {
    async fn new() -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            served_task_kinds: vec!["Probe"],
            transactional: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        Self { base }
    }

    fn service(catalog: &Catalog) -> Arc<TaskQueueService> {
        catalog.get_one().unwrap()
    }

    /// Applies a probe and has it admitted into the queue
    async fn enqueue_probe(&self) -> TaskResourceState {
        let id = *self.apply_probe_as_admin().await.id();
        self.settle().await;
        self.task(&id).await
    }

    /// The status generation as the transaction of `catalog` sees it
    async fn status_generation_in(catalog: &Catalog, id: &ResourceID) -> u64 {
        let task = Self::service(catalog).load(id).await.unwrap();
        task.headers().status_generation
    }

    /// Claims the next probe in a transaction that is rolled back, while
    /// another one changes the status of its task
    async fn claim_interrupted_by_a_status_write(&self) {
        let outer_catalog = self.catalog().clone();
        in_rolled_back_transaction(self.catalog(), |catalog| async move {
            let service = TaskQueueService::new(
                catalog.get_one().unwrap(),
                catalog.get_one().unwrap(),
                Arc::new(InterruptingEventStore {
                    inner: catalog.get_one().unwrap(),
                    outer_catalog,
                }),
            );
            let claimed = service
                .claim_next(
                    &TaskKind::try_new("Probe").unwrap(),
                    &WorkerId::new("test"),
                    &[],
                    Utc::now(),
                )
                .await;
            assert_matches!(claimed, Err(ClaimNextError::Interrupted));
        })
        .await;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type TaskEvent = <TaskResourceState as Projection>::Event;

/// The events of tasks, whose reader finds the task changed right after it read
/// it: another transaction starts its reconciliation
struct InterruptingEventStore {
    inner: Arc<dyn EventStore<TaskResourceState>>,
    /// Outside the transaction of the reader
    outer_catalog: Catalog,
}

impl InterruptingEventStore {
    async fn interrupt(&self, id: ResourceID) {
        in_committed_transaction(&self.outer_catalog, |catalog| async move {
            catalog
                .get_one::<dyn ResourceLifecycleService<TaskResource>>()
                .unwrap()
                .begin_reconciliation(&id, None)
                .await
                .unwrap()
                .expect("the task should need a reconciliation");
        })
        .await;
    }
}

#[async_trait::async_trait]
impl EventStore<TaskResourceState> for InterruptingEventStore {
    async fn total_events_stored(&self) -> Result<usize, InternalError> {
        self.inner.total_events_stored().await
    }

    fn get_all_events(&self, opts: GetEventsOpts) -> EventStream<'_, TaskEvent> {
        self.inner.get_all_events(opts)
    }

    fn get_events(&self, id: &ResourceID, opts: GetEventsOpts) -> EventStream<'_, TaskEvent> {
        let interruption = futures::stream::once(self.interrupt(*id)).filter_map(|()| ready(None));
        Box::pin(self.inner.get_events(id, opts).chain(interruption))
    }

    async fn save_events(
        &self,
        id: &ResourceID,
        maybe_prev_stored_event_id: Option<EventID>,
        events: Vec<TaskEvent>,
    ) -> Result<EventID, SaveEventsError> {
        self.inner
            .save_events(id, maybe_prev_stored_event_id, events)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
