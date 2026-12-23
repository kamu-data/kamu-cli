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
use init_on_startup::InitOnStartup;
use kamu_accounts::Principal;
use kamu_resources::{
    CreationOrigin,
    CreationProvenance,
    DeclarativeResourceState,
    NODE_RESOURCE_OWNER,
    ResourceController,
    ResourceID,
    ResourceLifecycleService,
    ResourceListColumnValue,
    ResourcePhase,
};
use kamu_task_system::{
    NewTaskQueueEntry,
    ProbeTaskKind,
    TaskErrorPayload,
    TaskExecutionIdentity,
    TaskKind,
    TaskListColumns,
    TaskQueueRepository,
    TaskResource,
    TaskResourceState,
    TypedTaskKind,
    UnsupportedTaskKind,
};
use kamu_task_system_services::TaskController;
use kamu_task_system_services::testing::{
    BaseTaskServiceHarness,
    BaseTaskServiceHarnessOpts,
    FakeDatasetTaskKind,
};
use pretty_assertions::assert_eq;
use serde_json::json;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_admission_queues_the_task_to_run_as_its_creator() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;

    let id = harness.apply_probe(Some("key-1")).await;
    harness.settle().await;

    let task = harness.task(&id).await;
    let lifecycle = BaseTaskServiceHarness::lifecycle(&task);
    assert_eq!(lifecycle.status, odf::metadata::tasks::TaskStatus::Queued);
    assert!(lifecycle.timing.queued_at.is_some());
    assert_eq!(task.status().phase, ResourcePhase::Ready);
    assert_eq!(
        TaskControllerHarness::identity(&task),
        Some(BaseTaskServiceHarness::principal(
            BaseTaskServiceHarness::ADMIN
        ))
    );

    let entry = harness.claim_entry("Probe").await.unwrap();
    assert_eq!(entry.task_id, id);
    assert_eq!(entry.concurrency_key.unwrap().as_ref(), "key-1");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_task_created_by_the_node_runs_as_its_owner() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;

    let node = NODE_RESOURCE_OWNER.clone();
    let alice = harness.ensure_test_account("alice").await;
    for (owner, principal) in [
        (node, Principal::Node.handle().unwrap()),
        (alice, BaseTaskServiceHarness::principal("alice")),
    ] {
        let id = harness.apply_probe_by_node(owner).await;
        harness.settle().await;

        let task = harness.task(&id).await;
        assert_eq!(TaskControllerHarness::identity(&task), Some(principal));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_kind_no_worker_serves_is_rejected_and_deleted() {
    let harness = TaskControllerHarness::serving(&[]).await;

    let id = harness.apply_probe(None).await;
    harness.settle().await;

    let task = harness.task(&id).await;
    assert_eq!(task.status().phase, ResourcePhase::Deleted);
    let lifecycle = BaseTaskServiceHarness::lifecycle(&task);
    assert_eq!(lifecycle.status, odf::metadata::tasks::TaskStatus::Finished);
    assert!(lifecycle.timing.finished_at.is_some());
    assert_eq!(lifecycle.timing.cancellation_requested_at, None);
    let expected_error = UnsupportedTaskKind {
        task_kind: ProbeTaskKind::KIND.to_string(),
    };
    assert_eq!(
        lifecycle.outcome,
        Some(odf::metadata::tasks::TaskOutcome::Failed(
            odf::metadata::tasks::TaskOutcomeFailed {
                message: format!("No worker serves tasks of kind '{}'", ProbeTaskKind::KIND),
                recoverable: false,
                error: Some(expected_error.to_task_error().unwrap()),
            }
        ))
    );
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_list_columns_show_how_far_the_task_got() {
    let harness = TaskControllerHarness::serving(&["Probe"]).await;
    harness.add_dataset("alice", "foo").await;

    let transform = harness
        .apply_task_as_admin(BaseTaskServiceHarness::fake_dataset_spec(
            "Dataset:alice/foo",
            json!({}),
        ))
        .await;
    assert_eq!(
        TaskControllerHarness::list_columns(&transform),
        [
            format!(
                "kind: {}",
                FakeDatasetTaskKind::KIND.rsplit('/').next().unwrap()
            ),
            "target: alice/foo".to_string(),
            format!("createdAt: {}", transform.headers().created_at),
            "taskStatus: Pending".to_string(),
        ]
    );

    let probe = harness.apply_probe(None).await;
    harness.settle().await;
    harness.claim_task(&probe).await;
    let probe = harness.task(&probe).await;
    let timing = BaseTaskServiceHarness::lifecycle(&probe).timing;
    assert_eq!(
        TaskControllerHarness::list_columns(&probe),
        [
            "kind: Probe".to_string(),
            format!("createdAt: {}", probe.headers().created_at),
            "taskStatus: Running".to_string(),
            format!("startedAt: {}", timing.started_at.unwrap()),
        ]
    );

    let transform = harness.task(&transform.headers().id).await;
    let timing = BaseTaskServiceHarness::lifecycle(&transform).timing;
    assert_eq!(
        TaskControllerHarness::list_columns(&transform),
        [
            format!(
                "kind: {}",
                FakeDatasetTaskKind::KIND.rsplit('/').next().unwrap()
            ),
            "target: alice/foo".to_string(),
            format!("createdAt: {}", transform.headers().created_at),
            "taskStatus: Finished".to_string(),
            "outcome: Failed".to_string(),
            format!("finishedAt: {}", timing.finished_at.unwrap()),
            format!(
                "error: UnsupportedTaskKind: No worker serves tasks of kind '{}'",
                FakeDatasetTaskKind::KIND
            ),
        ]
    );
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
    assert_eq!(harness.claim_entry("Probe").await.unwrap().task_id, id);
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
    let execution = harness.claim_task(&id).await;

    harness.request_deletion(&id).await;
    harness.settle().await;

    let waiting = harness.task(&id).await;
    assert_eq!(waiting.status().phase, ResourcePhase::Deleting);
    assert_eq!(
        BaseTaskServiceHarness::lifecycle(&waiting).status,
        odf::metadata::tasks::TaskStatus::Running
    );

    execution.cancel().await.unwrap();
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
        BaseTaskServiceHarness::lifecycle(&task).status,
        odf::metadata::tasks::TaskStatus::Queued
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
        BaseTaskServiceHarness::lifecycle(&task).status,
        odf::metadata::tasks::TaskStatus::Pending
    );
    assert_eq!(TaskControllerHarness::identity(&task), None);
    assert_eq!(task.status().phase, ResourcePhase::Reconciling);

    harness.remove_directly(&id).await;
    harness.process(&id).await;

    assert_eq!(
        BaseTaskServiceHarness::lifecycle(&harness.task(&id).await).status,
        odf::metadata::tasks::TaskStatus::Queued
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
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        Self { base }
    }

    fn list_columns(task: &TaskResourceState) -> Vec<String> {
        TaskListColumns::values(task)
            .into_iter()
            .map(|column| match column.value {
                ResourceListColumnValue::String(value) => format!("{}: {value}", column.key),
                ResourceListColumnValue::DateTime(value) => format!("{}: {value}", column.key),
                value @ (ResourceListColumnValue::UInt64(_) | ResourceListColumnValue::Bool(_)) => {
                    panic!("unexpected value of {}: {value:?}", column.key)
                }
            })
            .collect()
    }

    fn probe(concurrency_key: Option<&str>) -> serde_json::Value {
        match concurrency_key {
            Some(key) => BaseTaskServiceHarness::probe_spec(json!({"concurrencyKey": key})),
            None => BaseTaskServiceHarness::probe_spec(json!({})),
        }
    }

    async fn apply_probe(&self, concurrency_key: Option<&str>) -> ResourceID {
        *self
            .apply_task_as_admin(Self::probe(concurrency_key))
            .await
            .id()
    }

    /// Applied by the node into the account of `owner`, as a flow does
    async fn apply_probe_by_node(&self, owner: odf::ResourceOwnerHandle) -> ResourceID {
        let mut params = self
            .apply_params(BaseTaskServiceHarness::ADMIN, None, None, Self::probe(None))
            .await;
        params.headers.account = Some(owner.into());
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

    fn identity(task: &TaskResourceState) -> Option<odf::metadata::auth::PrincipalHandle> {
        task.status()
            .conditions
            .get::<TaskExecutionIdentity>()
            .transpose()
            .unwrap()
            .map(|identity| identity.principal)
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

    /// An entry of the task in the queue before its admission writes one
    async fn enqueue_directly(&self, id: &ResourceID) {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            let entry = NewTaskQueueEntry {
                task_id: id,
                task_kind: TaskKind::try_new("Probe").unwrap(),
                concurrency_key: None,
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
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
