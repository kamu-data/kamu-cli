// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use std::sync::Arc;

use chrono::Utc;
use database_common::testing::in_committed_transaction;
use event_sourcing::EventStore;
use init_on_startup::InitOnStartup;
use kamu_accounts::Principal;
use kamu_resources::{
    CreationOrigin,
    CreationProvenance,
    DeclarativeResourceState,
    ResourceConditionsPatch,
    ResourceController,
    ResourceID,
    ResourceLifecycleService,
    ResourcePhase,
};
use kamu_task_system::{
    ClaimToken,
    KamuTaskKind,
    NewTaskQueueEntry,
    TaskErrorPayload,
    TaskExecutionIdentity,
    TaskKind,
    TaskLifecycleConditions,
    TaskPriority,
    TaskQueueEntry,
    TaskQueueRepository,
    TaskResource,
    TaskResourceState,
    TaskTiming,
    UnsupportedTaskKind,
    WorkerId,
};
use kamu_task_system_services::TaskController;
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use odf::metadata::tasks::{TaskOutcome, TaskOutcomeCancelled, TaskOutcomeFailed, TaskStatus};
use pretty_assertions::assert_eq;
use serde_json::json;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_admission_queues_the_task_to_run_as_its_creator() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;

    let id = harness.apply_probe(Some("key-1")).await;
    harness.settle().await;

    let task = harness.task(&id).await;
    let lifecycle = TaskControllerHarness::lifecycle(&task);
    assert_eq!(lifecycle.status, TaskStatus::Queued);
    assert!(lifecycle.timing.queued_at.is_some());
    assert_eq!(task.status().phase, ResourcePhase::Ready);
    assert_eq!(
        TaskControllerHarness::identity(&task),
        Some(BaseTaskServiceHarness::principal(
            BaseTaskServiceHarness::ADMIN
        ))
    );

    let entry = harness.claim("Probe").await.unwrap();
    assert_eq!(entry.task_id, id);
    assert_eq!(entry.concurrency_key.unwrap().as_ref(), "key-1");
    assert_eq!(entry.priority, TaskPriority::default());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_task_created_by_the_node_runs_as_the_node() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;

    let id = harness.apply_probe_by_node().await;
    harness.settle().await;

    let task = harness.task(&id).await;
    assert_eq!(
        TaskControllerHarness::identity(&task),
        Some(Principal::Node.handle().unwrap())
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_kind_no_worker_serves_is_rejected_and_deleted() {
    let harness = TaskControllerHarness::serving(&[]).await;

    let id = harness.apply_probe(None).await;
    harness.settle().await;

    let task = harness.task(&id).await;
    assert_eq!(task.status().phase, ResourcePhase::Deleted);
    let lifecycle = TaskControllerHarness::lifecycle(&task);
    assert_eq!(lifecycle.status, TaskStatus::Finished);
    assert!(lifecycle.timing.finished_at.is_some());
    assert_eq!(lifecycle.timing.cancellation_requested_at, None);
    let expected_error = UnsupportedTaskKind {
        task_kind: KamuTaskKind::Probe.uri().to_string(),
    };
    assert_eq!(
        lifecycle.outcome,
        Some(TaskOutcome::Failed(TaskOutcomeFailed {
            message: format!(
                "No worker serves tasks of kind '{}'",
                KamuTaskKind::Probe.uri()
            ),
            recoverable: false,
            error: Some(expected_error.to_task_error().unwrap()),
        }))
    );
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_label_edit_after_admission_only_records_the_generation() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;
    let id = harness.apply_probe(None).await;
    harness.settle().await;
    let admitted = harness.task(&id).await;

    harness.relabel_probe(&admitted).await;
    harness.settle().await;

    let relabelled = harness.task(&id).await;
    assert_eq!(relabelled.headers().generation, 2);
    assert_eq!(relabelled.status().reconciled_generation, Some(2));
    assert_eq!(relabelled.status().conditions, admitted.status().conditions);
    assert_eq!(harness.claim("Probe").await.unwrap().task_id, id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_pending_task_is_cancelled_on_deletion() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;
    let id = harness.apply_probe(None).await;

    harness.request_deletion(&id).await;
    harness.settle().await;

    harness.assert_cancelled(&id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_queued_task_is_cancelled_and_leaves_the_queue_on_deletion() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;
    let id = harness.apply_probe(None).await;
    harness.settle().await;

    harness.request_deletion(&id).await;
    harness.settle().await;

    harness.assert_cancelled(&id).await;
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_running_task_is_deleted_once_its_worker_finishes_it() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;
    let id = harness.apply_probe(None).await;
    harness.settle().await;
    let claim_token = harness.start_running(&id).await;

    harness.request_deletion(&id).await;
    harness.settle().await;

    let waiting = harness.task(&id).await;
    assert_eq!(waiting.status().phase, ResourcePhase::Deleting);
    assert_eq!(
        TaskControllerHarness::lifecycle(&waiting).status,
        TaskStatus::Running
    );

    harness.finish_cancelled(&id, &claim_token).await;
    harness.settle().await;

    harness.assert_cancelled(&id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_the_controller_does_not_react_to_its_own_writes_again() {
    let harness = TaskControllerHarness::serving(&[]).await;
    let id = harness.apply_probe(None).await;
    harness.settle().await;
    let settled = harness.task(&id).await;

    harness.process(&id).await;
    harness.settle().await;

    assert_eq!(harness.task(&id).await.headers(), settled.headers());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_an_admission_interrupted_after_its_start_is_resumed_at_startup() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;
    let id = harness.apply_probe(None).await;
    harness.begin_reconciliation(&id).await;

    harness.run_startup_scan().await;

    let task = harness.task(&id).await;
    assert_eq!(
        TaskControllerHarness::lifecycle(&task).status,
        TaskStatus::Queued
    );
    assert_eq!(task.status().phase, ResourcePhase::Ready);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_cancellation_left_by_a_restart_is_completed_at_startup() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;
    let id = harness.apply_probe(None).await;
    harness.settle().await;
    harness.request_deletion(&id).await;

    harness.run_startup_scan().await;

    harness.assert_cancelled(&id).await;
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_admission_writes_its_conditions_and_queue_entry_together() {
    let harness = TaskControllerHarness::serving_transactionally(&["Probe"]).await;
    let id = harness.apply_probe(None).await;
    harness.enqueue_directly(&id).await;

    harness.process_fails(&id).await;

    let task = harness.task(&id).await;
    assert_eq!(
        TaskControllerHarness::lifecycle(&task).status,
        TaskStatus::Pending
    );
    assert_eq!(TaskControllerHarness::identity(&task), None);
    assert_eq!(task.status().phase, ResourcePhase::Reconciling);

    harness.remove_directly(&id).await;
    harness.process(&id).await;

    assert_eq!(
        TaskControllerHarness::lifecycle(&harness.task(&id).await).status,
        TaskStatus::Queued
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseTaskServiceHarness, base)]
struct TaskControllerHarness {
    base: BaseTaskServiceHarness,
}

impl TaskControllerHarness {
    async fn serving(task_kinds: &[&'static str]) -> Self {
        Self::new(task_kinds, false).await
    }

    async fn serving_transactionally(task_kinds: &[&'static str]) -> Self {
        Self::new(task_kinds, true).await
    }

    async fn new(task_kinds: &[&'static str], transactional: bool) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            served_task_kinds: task_kinds.to_vec(),
            transactional,
        })
        .await;
        Self { base }
    }

    fn probe_spec(concurrency_key: Option<&str>) -> serde_json::Value {
        match concurrency_key {
            Some(key) => json!({"kind": KamuTaskKind::Probe.uri(), "concurrencyKey": key}),
            None => json!({"kind": KamuTaskKind::Probe.uri()}),
        }
    }

    async fn apply_probe(&self, concurrency_key: Option<&str>) -> ResourceID {
        *self
            .apply_task_as_admin(Self::probe_spec(concurrency_key))
            .await
            .id()
    }

    /// Applied with the provenance of work of the node itself
    async fn apply_probe_by_node(&self) -> ResourceID {
        let mut params = self
            .apply_params(
                BaseTaskServiceHarness::ADMIN,
                None,
                None,
                Self::probe_spec(None),
            )
            .await;
        params.provenance = CreationProvenance {
            principal: Principal::Node.handle().unwrap(),
            origin: CreationOrigin::Internal {
                producer: "dev.kamu.test".to_string(),
                detail: None,
            },
        };
        *self
            .apply_use_case()
            .apply(params)
            .await
            .unwrap()
            .expect_applied()
            .state
            .id()
    }

    /// Applies the task's manifest again with a label, which changes its
    /// generation and nothing else
    async fn relabel_probe(&self, task: &TaskResourceState) {
        let mut params = self
            .apply_params(
                BaseTaskServiceHarness::ADMIN,
                Some(BaseTaskServiceHarness::ADMIN),
                Some(task.headers().name.as_str()),
                Self::probe_spec(None),
            )
            .await;
        params
            .headers
            .labels
            .as_mut()
            .unwrap()
            .entries
            .insert("env".parse().unwrap(), json!("prod").into());
        self.apply_use_case()
            .apply(params)
            .await
            .unwrap()
            .expect_applied();
    }

    async fn task(&self, id: &ResourceID) -> TaskResourceState {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            let event_store = catalog
                .get_one::<dyn EventStore<TaskResourceState>>()
                .unwrap();
            TaskResource::load(&id, event_store.as_ref())
                .await
                .unwrap()
                .as_ref()
                .clone()
        })
        .await
    }

    fn lifecycle(task: &TaskResourceState) -> TaskLifecycleConditions {
        TaskLifecycleConditions::read(&task.status().conditions).unwrap()
    }

    fn identity(task: &TaskResourceState) -> Option<odf::metadata::auth::PrincipalHandle> {
        task.status()
            .conditions
            .get::<TaskExecutionIdentity>()
            .transpose()
            .unwrap()
            .map(|identity| identity.principal)
    }

    async fn assert_cancelled(&self, id: &ResourceID) {
        let task = self.task(id).await;
        assert_eq!(task.status().phase, ResourcePhase::Deleted);
        let lifecycle = Self::lifecycle(&task);
        assert_eq!(lifecycle.status, TaskStatus::Finished);
        assert_eq!(
            lifecycle.outcome,
            Some(TaskOutcome::Cancelled(TaskOutcomeCancelled {}))
        );
        assert!(lifecycle.timing.finished_at.is_some());
        assert_eq!(
            lifecycle.timing.cancellation_requested_at,
            task.headers().deletion_requested_at
        );
    }

    fn lifecycle_service(
        catalog: &dill::Catalog,
    ) -> Arc<dyn ResourceLifecycleService<TaskResource>> {
        catalog.get_one().unwrap()
    }

    fn queue(catalog: &dill::Catalog) -> Arc<dyn TaskQueueRepository> {
        catalog.get_one().unwrap()
    }

    fn controller(&self) -> Arc<TaskController> {
        self.catalog().get_one().unwrap()
    }

    async fn process(&self, id: &ResourceID) {
        self.controller().process(id).await.unwrap();
    }

    async fn process_fails(&self, id: &ResourceID) {
        assert!(self.controller().process(id).await.is_err());
    }

    async fn run_startup_scan(&self) {
        self.controller().run_initialization().await.unwrap();
    }

    async fn request_deletion(&self, id: &ResourceID) {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            Self::lifecycle_service(&catalog)
                .request_deletion(&[id])
                .await
                .unwrap();
        })
        .await;
    }

    async fn begin_reconciliation(&self, id: &ResourceID) {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            Self::lifecycle_service(&catalog)
                .begin_reconciliation(&id, None)
                .await
                .unwrap()
                .unwrap();
        })
        .await;
    }

    async fn claim(&self, task_kind: &str) -> Option<TaskQueueEntry> {
        let task_kind = TaskKind::try_new(task_kind).unwrap();
        in_committed_transaction(self.catalog(), |catalog| async move {
            Self::queue(&catalog)
                .claim(&task_kind, &WorkerId::new("test"), Utc::now(), &[])
                .await
                .unwrap()
        })
        .await
    }

    async fn queue_is_empty(&self) -> bool {
        in_committed_transaction(self.catalog(), |catalog| async move {
            Self::queue(&catalog).stats().await.unwrap().is_empty()
        })
        .await
    }

    /// An entry of the task in the queue before its admission writes one
    async fn enqueue_directly(&self, id: &ResourceID) {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            let entry = NewTaskQueueEntry {
                task_id: id,
                task_kind: TaskKind::try_new("Probe").unwrap(),
                concurrency_key: None,
                priority: TaskPriority::default(),
            };
            Self::queue(&catalog)
                .enqueue(entry, Utc::now())
                .await
                .unwrap();
        })
        .await;
    }

    async fn remove_directly(&self, id: &ResourceID) {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            Self::queue(&catalog).remove(&id).await.unwrap();
        })
        .await;
    }

    /// Claims the task's entry and records it `Running`, as a worker does
    async fn start_running(&self, id: &ResourceID) -> ClaimToken {
        let task = self.task(id).await;
        let entry = self.claim("Probe").await.unwrap();
        assert_eq!(entry.task_id, *id);
        let lifecycle = Self::lifecycle(&task);
        let patch = ResourceConditionsPatch::new()
            .set(TaskStatus::Running)
            .set(TaskTiming {
                started_at: Some(Utc::now()),
                ..lifecycle.timing
            });
        self.update_conditions(&task, patch).await;
        entry.claim.unwrap().claim_token
    }

    /// Completes the claim and records the task cancelled, as a worker that
    /// saw the deletion request does
    async fn finish_cancelled(&self, id: &ResourceID, claim_token: &ClaimToken) {
        let task = self.task(id).await;
        let patch =
            Self::lifecycle(&task).cancelled(Utc::now(), task.headers().deletion_requested_at);
        let claim_token = *claim_token;
        in_committed_transaction(self.catalog(), |catalog| async move {
            Self::queue(&catalog).complete(&claim_token).await.unwrap();
        })
        .await;
        self.update_conditions(&task, patch).await;
    }

    async fn update_conditions(&self, task: &TaskResourceState, patch: ResourceConditionsPatch) {
        let id = *task.id();
        let expected = task.headers().status_generation;
        in_committed_transaction(self.catalog(), |catalog| async move {
            Self::lifecycle_service(&catalog)
                .update_conditions(&id, expected, &patch)
                .await
                .unwrap();
        })
        .await;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
