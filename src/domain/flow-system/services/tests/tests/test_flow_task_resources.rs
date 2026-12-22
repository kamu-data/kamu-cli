// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use database_common::testing::in_committed_transaction;
use database_common::{DatabaseTransactionRunner, PaginationOpts};
use dill::{CatalogBuilder, Singleton, component, interface, meta, scope};
use event_sourcing::{EventID, EventStore, EventStream, SaveEventsError};
use futures::TryStreamExt;
use init_on_startup::InitOnStartup;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_adapter_flow_dataset::{MockTransformFlowEvaluator, transform_dataset_binding};
use kamu_adapter_task_dataset::{TaskResultDatasetUpdate, TransformResultPayload};
use kamu_core::{DatasetUpdateKind, MockDatasetUpdateKindResolver, TransformStatus};
use kamu_datasets::{
    DatasetDependenciesMessage,
    MESSAGE_PRODUCER_KAMU_DATASET_DEPENDENCY_GRAPH_SERVICE,
};
use kamu_flow_system::*;
use kamu_flow_system_inmem::{InMemoryFlowEventStore, InMemoryFlowSystemEventBridge};
use kamu_flow_system_services::{FlowAgentImpl, FlowCompletionMetrics, FlowTaskMessageConsumer};
use kamu_resources::{
    ApplyResourceParams,
    CreationOrigin,
    CreationProvenance,
    DeclarativeResourceState,
    NODE_RESOURCE_OWNER,
    NonResourceOwner,
    ResourceLifecycleMessage,
    ResourceName,
    ResourceRepository,
    ResourceScope,
    ResourceSearchFilter,
    ResourceVisibility,
};
use kamu_task_system::{
    GetTaskError,
    KamuTaskKind,
    LogicalPlan,
    LogicalPlanProbe,
    MESSAGE_PRODUCER_KAMU_TASK_AGENT,
    ProbeOutcome,
    ProbeParams,
    TaskError,
    TaskID,
    TaskMetadata,
    TaskOutcome,
    TaskPayload,
    TaskProgressMessage,
    TaskResourceSpec,
    TaskResult,
    TaskScheduler,
    TaskSpecProbe,
    TaskState,
};
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use kamu_task_system_services::{OnCancellation, TaskExecution};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use messaging_outbox::{
    Message,
    MessageConsumerT,
    OutboxExt,
    OutboxMessageBoundary,
    OutboxMessageBridge,
};
use pretty_assertions::assert_eq;
use time_source::FakeSystemTimeSource;
use uuid::Uuid;

use crate::tests::FlowHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_new_task_system_runs_a_supported_flow_as_a_task_resource() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_flow().await;

    let task_id = harness.activate_task(flow_id).await;

    let scheduled = harness.scheduled_task(flow_id).await.unwrap();
    assert_eq!(scheduled.task_id, task_id);
    assert!(!harness.is_legacy_task(task_id).await);

    let task = harness.task(&scheduled.task_resource_id.unwrap()).await;
    assert_eq!(task.headers().account.name, TEST_ACCOUNT);
    assert_eq!(task.spec().kind(), KamuTaskKind::Probe.uri());

    let owners = task.headers().owner_references.as_deref().unwrap();
    assert_eq!(
        owners
            .iter()
            .map(|owner| (&owner.r#type, owner.id, owner.name.as_str()))
            .collect::<Vec<_>>(),
        vec![(
            odf::metadata::flows::FlowRun::type_uri(),
            harness.flow_resource_id(flow_id).await,
            format!("flow-{flow_id}").as_str(),
        )]
    );

    assert_eq!(
        CreationProvenance::from_conditions(&task.status().conditions).unwrap(),
        Some(CreationProvenance {
            principal: Principal::Node.handle().unwrap(),
            origin: CreationOrigin::Internal {
                producer: FLOW_AGENT_NAME.to_string(),
                detail: Some(flow_id.to_string()),
            },
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_new_task_system_runs_both_kinds_of_tasks_side_by_side() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let resource_flow_id = harness.create_flow(TestFlowTask::Resource).await;
    let legacy_flow_id = harness.create_flow(TestFlowTask::LegacyOnly).await;

    let first_task_id = harness.activate_task(legacy_flow_id).await;
    let second_task_id = harness.activate_task(resource_flow_id).await;

    assert_ne!(first_task_id, second_task_id);
    assert!(harness.is_legacy_task(first_task_id).await);
    assert!(!harness.is_legacy_task(second_task_id).await);

    let scheduled = harness.scheduled_task(legacy_flow_id).await.unwrap();
    assert_eq!(scheduled.task_resource_id, None);
    let legacy_flow = harness.flow(legacy_flow_id).await;
    assert_eq!(legacy_flow.last_task_resource_id, None);
    assert_eq!(harness.count_task_resources().await, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_legacy_task_system_runs_a_supported_flow_as_a_legacy_task() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::Legacy).await;
    let flow_id = harness.create_flow(TestFlowTask::Resource).await;

    let task_id = harness.activate_task(flow_id).await;

    assert!(harness.is_legacy_task(task_id).await);
    let scheduled = harness.scheduled_task(flow_id).await.unwrap();
    assert_eq!(scheduled.task_resource_id, None);
    assert_eq!(harness.count_task_resources().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_rejected_task_resource_fails_the_flow_for_good() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness
        .create_flow_with_retries(TestFlowTask::RejectedResource, 3)
        .await;

    assert_matches!(harness.activate(flow_id).await, Ok(None));

    let flow = harness.flow(flow_id).await;
    assert_eq!(flow.status(), FlowStatus::Finished);
    assert_matches!(
        &flow.outcome,
        Some(FlowOutcome::Failed(error))
            if !error.recoverable
                && error.general_message().is_some_and(|message| {
                    message.starts_with("The task of the flow was refused: ")
                })
    );
    assert_eq!(flow.timing.scheduled_for_activation_at, None);
    assert_eq!(harness.flows_due_for_activation().await, Vec::new());
    assert_matches!(harness.scheduled_task(flow_id).await, None);
    assert_eq!(harness.count_task_resources().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_concurrent_change_of_the_flow_leaves_no_task_resource() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_flow().await;
    harness.change_flow_before_its_next_save();

    let err = harness.activate(flow_id).await.unwrap_err();

    let message = format!("{err:?}");
    assert!(message.contains("ConcurrentModification"), "{message}");
    assert_matches!(harness.scheduled_task(flow_id).await, None);
    assert_eq!(harness.count_task_resources().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_follows_its_task_resource_at_the_times_of_its_messages() {
    let (harness, flow_id, task_resource_id) = FlowTaskResourcesHarness::with_admitted_task().await;

    let started_at = harness.time_source().now();
    let execution = harness.claim_task(&task_resource_id).await;
    harness.settle_later().await;
    let flow = harness.flow(flow_id).await;
    assert_eq!(flow.status(), FlowStatus::Running);
    assert_eq!(flow.timing.running_since, Some(started_at));

    let finished_at = harness.time_source().now();
    harness
        .finish(&execution, FlowTaskResourcesHarness::success())
        .await;
    harness.settle_later().await;
    let flow = harness.flow(flow_id).await;
    assert_matches!(
        &flow.outcome,
        Some(FlowOutcome::Success(result)) if result.is_empty()
    );
    assert_eq!(flow.timing.completed_at, Some(finished_at));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_gets_the_outcome_of_its_task_resource() {
    use odf::metadata::tasks::{TaskOutcome as Outcome, TaskOutcomeNoOp};

    let failed = |recoverable| {
        FlowOutcome::Failed(TaskError::general(
            FlowTaskResourcesHarness::FAILURE,
            recoverable,
        ))
    };
    let cases = [
        (
            Outcome::NoOp(TaskOutcomeNoOp {}),
            FlowOutcome::Success(TaskResult::empty()),
        ),
        (FlowTaskResourcesHarness::failure(false), failed(false)),
        // Without a retry policy, not retried either
        (FlowTaskResourcesHarness::failure(true), failed(true)),
    ];

    for (task_outcome, flow_outcome) in cases {
        let (harness, flow_id) = FlowTaskResourcesHarness::with_flow().await;

        harness.run_attempt(flow_id, task_outcome).await;

        assert_eq!(harness.flow(flow_id).await.outcome, Some(flow_outcome));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_retries_a_failed_task_resource_with_a_new_one() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_retried_flow().await;

    let first_task = harness
        .run_attempt(flow_id, FlowTaskResourcesHarness::failure(true))
        .await;
    assert_eq!(harness.flow(flow_id).await.status(), FlowStatus::Retrying);

    let second_task = harness
        .run_attempt(flow_id, FlowTaskResourcesHarness::success())
        .await;
    assert_ne!(first_task, second_task);
    let flow = harness.flow(flow_id).await;
    assert_eq!(flow.task_ids.len(), 2);
    assert_matches!(flow.outcome, Some(FlowOutcome::Success(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_ignores_messages_of_an_earlier_task_resource() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_retried_flow().await;
    let first_task = harness
        .run_attempt(flow_id, FlowTaskResourcesHarness::failure(true))
        .await;
    harness.activate_task_resource(flow_id).await;
    let events = harness.flow_event_names(flow_id).await;

    harness.deliver_status_messages(&first_task).await;

    assert_eq!(harness.flow_event_names(flow_id).await, events);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_both_task_systems_leave_the_same_flow_events() {
    let mut events_by_system = Vec::new();

    for task_system in [FlowTaskSystem::Legacy, FlowTaskSystem::New] {
        let harness = FlowTaskResourcesHarness::new(task_system).await;
        let flow_id = harness
            .create_flow_with_retries(TestFlowTask::Resource, 1)
            .await;
        match task_system {
            FlowTaskSystem::Legacy => {
                let failed = TaskOutcome::Failed(TaskError::empty_recoverable());
                harness.run_legacy_attempt(flow_id, failed).await;
                let success = TaskOutcome::Success(TaskResult::empty());
                harness.run_legacy_attempt(flow_id, success).await;
            }
            FlowTaskSystem::New => {
                let failure = FlowTaskResourcesHarness::failure(true);
                harness.run_attempt(flow_id, failure).await;
                let success = FlowTaskResourcesHarness::success();
                harness.run_attempt(flow_id, success).await;
            }
        }
        assert_eq!(harness.flow(flow_id).await.status(), FlowStatus::Finished);
        events_by_system.push(harness.flow_event_names(flow_id).await);
    }

    assert_eq!(events_by_system[0], events_by_system[1]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_message_interrupted_by_a_change_of_the_flow_is_processed_again() {
    let (harness, flow_id, task_resource_id) = FlowTaskResourcesHarness::with_admitted_task().await;
    harness.claim_task(&task_resource_id).await;
    harness.change_flow_before_its_next_save();

    harness.settle().await;

    let flow = harness.flow(flow_id).await;
    assert_eq!(flow.status(), FlowStatus::Running);
    assert_eq!(flow.late_activation_causes.len(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The in-memory flow store keeps writes of a rolled-back transaction, so this
/// shows that the consumer goes on, not that the retry propagates again
#[test_log::test(tokio::test)]
async fn test_upstream_flow_and_the_consumer_survive_a_change_of_a_downstream_flow() {
    let (harness, flow_id, downstream_binding) =
        FlowTaskResourcesHarness::with_transform_flows(FlowTaskSystem::New).await;
    let downstream_flow_id = harness.create_flow_of(downstream_binding, None).await;
    harness.change_flow_before_its_next_save_of(downstream_flow_id);

    harness
        .run_attempt(flow_id, FlowTaskResourcesHarness::transform_success())
        .await;

    assert_matches!(
        harness.flow(flow_id).await.outcome,
        Some(FlowOutcome::Success(_))
    );
    let next_flow_id = harness
        .create_flow_of(harness.flow_binding(flow_id).await, None)
        .await;
    harness
        .run_attempt(next_flow_id, FlowTaskResourcesHarness::transform_success())
        .await;
    assert_matches!(
        harness.flow(next_flow_id).await.outcome,
        Some(FlowOutcome::Success(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_outcome_that_does_not_convert_fails_only_its_flow() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness
        .create_flow_with_retries(TestFlowTask::UndecodableResult, 1)
        .await;

    harness
        .run_attempt(flow_id, FlowTaskResourcesHarness::success())
        .await;

    let flow = harness.flow(flow_id).await;
    assert_eq!(flow.task_ids.len(), 1);
    assert_eq!(
        flow.outcome,
        Some(FlowOutcome::Failed(TaskError::general(
            "The outcome of the task could not be read",
            false
        )))
    );
    harness.assert_consumer_works().await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_task_without_a_flow_runs_on_its_own() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let unowned = harness.apply_probe(None).await;

    harness
        .run_task_resource(&unowned, FlowTaskResourcesHarness::success())
        .await;

    harness.assert_consumer_works().await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_task_of_a_missing_flow_is_cancelled() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;

    let task_resource_id = harness
        .apply_probe(Some(NonResourceOwner {
            r#type: odf::metadata::flows::FlowRun::type_uri().clone(),
            id: odf::ResourceID::new(Uuid::new_v4()),
            name: ResourceName::new_unchecked("flow-missing"),
        }))
        .await;

    harness.assert_cancelled(&task_resource_id).await;
    assert!(harness.queue_is_empty().await);
    harness.assert_consumer_works().await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_is_aborted_when_its_task_resource_is_cancelled() {
    for is_running in [false, true] {
        let (harness, flow_id, task_resource_id) =
            FlowTaskResourcesHarness::with_admitted_task().await;

        if is_running {
            let execution = harness.claim_task(&task_resource_id).await;
            harness.request_deletion(&task_resource_id).await;
            harness
                .finish(&execution, FlowTaskResourcesHarness::success())
                .await;
        } else {
            harness.request_deletion(&task_resource_id).await;
        }
        harness.settle().await;

        harness.assert_cancelled(&task_resource_id).await;
        let flow = harness.flow(flow_id).await;
        assert_eq!(flow.outcome, Some(FlowOutcome::Aborted));
        assert_eq!(flow.timing.running_since.is_some(), is_running);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_fails_when_its_task_resource_is_rejected() {
    let harness = FlowTaskResourcesHarness::serving(FlowTaskSystem::New, &[]).await;
    let flow_id = harness.create_flow(TestFlowTask::Resource).await;

    harness.activate_task_resource(flow_id).await;

    let flow = harness.flow(flow_id).await;
    assert_eq!(
        flow.outcome,
        Some(FlowOutcome::Failed(TaskError::general(
            format!(
                "No worker serves tasks of kind '{}'",
                KamuTaskKind::Probe.uri()
            ),
            false,
        )))
    );
    assert_eq!(flow.timing.running_since, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_keeps_running_while_its_task_resource_is_queued_again() {
    let (harness, flow_id, task_resource_id) = FlowTaskResourcesHarness::with_admitted_task().await;
    let started_at = harness.time_source().now();
    let execution = harness.claim_task(&task_resource_id).await;
    harness.settle_later().await;
    let events = harness.flow_event_names(flow_id).await;

    BaseTaskServiceHarness::abandon_claim(&execution).await;
    harness.settle_later().await;
    let execution = harness.claim_task(&task_resource_id).await;
    harness.settle_later().await;

    assert_eq!(harness.flow_event_names(flow_id).await, events);
    let flow = harness.flow(flow_id).await;
    assert_eq!(flow.status(), FlowStatus::Running);
    assert_eq!(flow.timing.running_since, Some(started_at));

    harness
        .finish(&execution, FlowTaskResourcesHarness::success())
        .await;
    harness.settle().await;
    assert_eq!(harness.flow(flow_id).await.status(), FlowStatus::Finished);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_ignores_repeated_messages_of_its_task_resource() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_retried_flow().await;

    for (outcome, status) in [
        (
            FlowTaskResourcesHarness::failure(true),
            FlowStatus::Retrying,
        ),
        (FlowTaskResourcesHarness::success(), FlowStatus::Finished),
    ] {
        let task_resource_id = harness.run_attempt(flow_id, outcome).await;
        let events = harness.flow_event_names(flow_id).await;

        harness.deliver_status_messages(&task_resource_id).await;

        assert_eq!(harness.flow_event_names(flow_id).await, events);
        assert_eq!(harness.flow(flow_id).await.status(), status);
    }
    assert_eq!(harness.count_succeeded_flows(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_completes_after_its_task_resource_was_purged() {
    let (harness, flow_id, task_resource_id) = FlowTaskResourcesHarness::with_admitted_task().await;
    let execution = harness.claim_task(&task_resource_id).await;
    harness
        .finish(&execution, FlowTaskResourcesHarness::success())
        .await;
    harness.purge(task_resource_id).await;

    harness.deliver_status_messages(&task_resource_id).await;

    assert_eq!(harness.flow(flow_id).await.status(), FlowStatus::Finished);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_cancelled_flow_cancels_its_queued_task_resource() {
    let (harness, flow_id, task_resource_id) = FlowTaskResourcesHarness::with_admitted_task().await;

    harness.cancel_flow(flow_id).await;

    harness
        .assert_flow_and_task_cancelled(flow_id, &task_resource_id)
        .await;
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_cancelled_flow_cancels_its_running_task_resource() {
    let (harness, flow_id, task_resource_id) = FlowTaskResourcesHarness::with_admitted_task().await;
    let execution = harness.claim_task(&task_resource_id).await;
    harness.settle().await;

    harness.cancel_flow(flow_id).await;
    let events = harness.flow_event_names(flow_id).await;
    assert_eq!(events.last(), Some(&"FlowEventAborted"));

    harness
        .finish(&execution, FlowTaskResourcesHarness::success())
        .await;
    harness.settle().await;

    harness
        .assert_flow_and_task_cancelled(flow_id, &task_resource_id)
        .await;
    assert_eq!(harness.flow_event_names(flow_id).await, events);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_flow_cancelled_before_its_retry_keeps_the_outcome_of_its_task() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_retried_flow().await;
    let failure = FlowTaskResourcesHarness::failure(true);
    let task_resource_id = harness.run_attempt(flow_id, failure.clone()).await;

    harness.cancel_flow(flow_id).await;

    assert_eq!(
        harness.flow(flow_id).await.outcome,
        Some(FlowOutcome::Aborted)
    );
    let task = harness.task(&task_resource_id).await;
    assert_eq!(
        BaseTaskServiceHarness::lifecycle(&task).outcome,
        Some(failure)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_cancelled_flow_leaves_its_earlier_legacy_task_alone() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness
        .create_flow_with_retries(TestFlowTask::ResourceOnRetry, 1)
        .await;
    let failed = TaskOutcome::Failed(TaskError::empty_recoverable());
    let legacy_task_id = harness.run_legacy_attempt(flow_id, failed).await;
    let task_resource_id = harness.activate_task_resource(flow_id).await;

    harness.cancel_flow(flow_id).await;

    harness
        .assert_flow_and_task_cancelled(flow_id, &task_resource_id)
        .await;
    let legacy_task = harness.legacy_task(legacy_task_id).await.unwrap();
    assert_eq!(legacy_task.timing.cancellation_requested_at, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_paused_trigger_cancels_the_task_resource() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_flow().await;
    harness.set_schedule(flow_id).await;
    let task_resource_id = harness.activate_task_resource(flow_id).await;
    harness.start_flow_agent().await;

    harness.pause_trigger(flow_id).await;
    harness.settle_flow_events().await;

    harness
        .assert_flow_and_task_cancelled(flow_id, &task_resource_id)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_removed_scope_cancels_the_task_resource() {
    let (harness, flow_id, task_resource_id) = FlowTaskResourcesHarness::with_admitted_task().await;

    harness.remove_scope(flow_id).await;
    harness.settle_flow_events().await;

    harness
        .assert_flow_and_task_cancelled(flow_id, &task_resource_id)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_cancelled_flow_ignores_its_purged_task_resource() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_retried_flow().await;
    let task_resource_id = harness
        .run_attempt(flow_id, FlowTaskResourcesHarness::failure(true))
        .await;
    harness.purge(task_resource_id).await;

    harness.cancel_flow(flow_id).await;

    assert_eq!(
        harness.flow(flow_id).await.outcome,
        Some(FlowOutcome::Aborted)
    );
    harness.assert_consumer_works().await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_cancelled_task_resource_pauses_only_a_schedule() {
    let schedule = FlowTriggerRule::Schedule(Duration::days(1).into());
    let reactive = FlowTriggerRule::Reactive(ReactiveRule::new(
        BatchingRule::immediate(),
        BreakingChangeRule::NoAction,
    ));

    for (rule, expected_status) in [
        (schedule, FlowTriggerStatus::PausedByUser),
        (reactive, FlowTriggerStatus::Active),
    ] {
        let (harness, flow_id) = FlowTaskResourcesHarness::with_flow().await;
        harness.set_trigger(flow_id, rule).await;
        let task_resource_id = harness.activate_task_resource(flow_id).await;

        harness.request_deletion(&task_resource_id).await;
        harness.settle().await;

        harness
            .assert_flow_and_task_cancelled(flow_id, &task_resource_id)
            .await;
        assert_eq!(harness.trigger_status(flow_id).await, expected_status);
        assert_eq!(harness.pending_flow(flow_id).await, None);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_task_resource_finishing_despite_its_deletion_keeps_the_schedule() {
    let (harness, flow_id) = FlowTaskResourcesHarness::with_flow().await;
    harness.set_schedule(flow_id).await;
    let task_resource_id = harness.activate_task_resource(flow_id).await;
    let execution = harness.claim_task(&task_resource_id).await;

    harness.request_deletion(&task_resource_id).await;
    execution
        .finish(FlowTaskResourcesHarness::success(), OnCancellation::Finish)
        .await
        .unwrap();
    harness.settle().await;

    assert_matches!(
        harness.flow(flow_id).await.outcome,
        Some(FlowOutcome::Success(_))
    );
    assert_eq!(
        harness.trigger_status(flow_id).await,
        FlowTriggerStatus::Active
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_schedule_set_while_the_flow_has_a_task_leaves_the_flow_alone() {
    for is_running in [false, true] {
        let (harness, flow_id, maybe_execution) =
            FlowTaskResourcesHarness::with_task_of_started_agent(is_running).await;
        let events = harness.flow_event_names(flow_id).await;

        let just_before_the_flow = harness.time_source().now() - Duration::seconds(1);
        let schedule = FlowTriggerRule::Schedule(Duration::days(1).into());
        harness
            .set_trigger_at(just_before_the_flow, flow_id, schedule)
            .await;
        harness.settle().await;
        assert_eq!(harness.flow_event_names(flow_id).await, events);

        harness.finish_flow(flow_id, maybe_execution).await;
        assert!(harness.pending_flow(flow_id).await.is_some());

        // The agent still follows the changes of triggers
        harness.pause_trigger(flow_id).await;
        harness.settle().await;
        assert_eq!(harness.pending_flow(flow_id).await, None);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_manual_run_while_the_flow_has_a_task_leaves_the_flow_alone() {
    for is_running in [false, true] {
        let (harness, flow_id, maybe_execution) =
            FlowTaskResourcesHarness::with_task_of_started_agent(is_running).await;
        let flow = harness.flow(flow_id).await;

        let just_before_the_flow = harness.time_source().now() - Duration::seconds(1);
        let requested_flow = harness
            .run_manually_with_rule_at(just_before_the_flow, flow_id)
            .await;

        assert_eq!(requested_flow.flow_id, flow_id);
        assert_eq!(requested_flow.timing, flow.timing);
        assert_eq!(requested_flow.config_snapshot, None);
        assert_eq!(requested_flow.late_activation_causes.len(), 1);

        harness.finish_flow(flow_id, maybe_execution).await;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_system_gc_flow_runs_as_a_probe_of_the_node() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness.create_gc_flow(None).await;

    let task_resource_id = harness.activate_task_resource(flow_id).await;

    let task = harness.task(&task_resource_id).await;
    assert_eq!(task.headers().account, *NODE_RESOURCE_OWNER);
    let owners = task.headers().owner_references.as_deref().unwrap();
    assert_eq!(
        owners.iter().map(|owner| owner.id).collect::<Vec<_>>(),
        vec![harness.flow_resource_id(flow_id).await]
    );
    assert_matches!(
        task.spec(),
        TaskResourceSpec::Probe(TaskSpecProbe {
            params: ProbeParams {
                duration: Some(duration),
                outcome: Some(ProbeOutcome::Success),
                ..
            },
            ..
        }) if **duration == GC_TASK_DURATION
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_system_gc_flow_runs_as_a_legacy_task_of_the_same_duration() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::Legacy).await;
    let flow_id = harness.create_gc_flow(None).await;

    let task_id = harness.activate_task(flow_id).await;

    assert_eq!(
        harness.legacy_task(task_id).await.unwrap().logical_plan,
        LogicalPlanProbe {
            dataset_id: None,
            busy_time: Some(GC_TASK_DURATION),
            end_with_outcome: Some(TaskOutcome::Success(TaskResult::empty())),
            fail_planning_with: None,
        }
        .into_logical_plan()
    );
    assert_eq!(harness.flow(flow_id).await.last_task_resource_id, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_system_gc_flow_runs_again_on_its_schedule() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness.create_gc_flow(None).await;
    harness.start_flow_agent().await;
    harness.set_schedule(flow_id).await;
    harness.settle().await;

    harness
        .run_attempt(flow_id, FlowTaskResourcesHarness::success())
        .await;
    harness.settle_flow_events().await;

    assert_matches!(
        harness.flow(flow_id).await.outcome,
        Some(FlowOutcome::Success(_))
    );
    let next_flow_id = harness.pending_flow(flow_id).await.unwrap();
    assert_ne!(next_flow_id, flow_id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_system_gc_flow_is_retried() {
    let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness
        .create_gc_flow(Some(FlowTaskResourcesHarness::retry_at_once(1)))
        .await;

    for outcome in [
        FlowTaskResourcesHarness::failure(true),
        FlowTaskResourcesHarness::success(),
    ] {
        harness.run_attempt(flow_id, outcome).await;
    }

    let flow = harness.flow(flow_id).await;
    assert_eq!(flow.task_ids.len(), 2);
    assert_matches!(flow.outcome, Some(FlowOutcome::Success(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_system_gc_flow_is_cancelled_together_with_its_task() {
    for is_flow_cancelled in [true, false] {
        let harness = FlowTaskResourcesHarness::new(FlowTaskSystem::New).await;
        let flow_id = harness.create_gc_flow(None).await;
        harness.set_schedule(flow_id).await;
        let task_resource_id = harness.activate_task_resource(flow_id).await;

        if is_flow_cancelled {
            harness.cancel_flow(flow_id).await;
        } else {
            harness.request_deletion(&task_resource_id).await;
            harness.settle().await;
        }

        harness
            .assert_flow_and_task_cancelled(flow_id, &task_resource_id)
            .await;
        assert_eq!(
            harness.trigger_status(flow_id).await,
            FlowTriggerStatus::PausedByUser
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_system_gc_flow_needs_the_system_scope() {
    for task_system in [FlowTaskSystem::Legacy, FlowTaskSystem::New] {
        let harness = FlowTaskResourcesHarness::new(task_system).await;
        let scope = FlowScope::new(serde_json::json!({ FLOW_SCOPE_ATTRIBUTE_TYPE: "Other" }));
        let flow_id = harness
            .create_flow_of(FlowBinding::new(FLOW_TYPE_SYSTEM_GC, scope), None)
            .await;

        harness.activate(flow_id).await.unwrap_err();

        assert!(harness.scheduled_task(flow_id).await.is_none());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_flow_passes_its_result_on_in_both_task_systems() {
    let old_head = odf::Multihash::from_digest_sha3_256(b"old");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new");
    let increment = odf::dataset::MetadataChainIncrementInterval {
        num_blocks: 1,
        num_records: 5,
        updated_watermark: None,
    };
    let expected = TaskResultDatasetUpdate::Updated {
        old_head: Some(old_head.clone()),
        new_head: new_head.clone(),
        has_more: false,
        increment,
    }
    .into_task_result();

    for task_system in [FlowTaskSystem::Legacy, FlowTaskSystem::New] {
        let (harness, flow_id, downstream_binding) =
            FlowTaskResourcesHarness::with_transform_flows(task_system).await;

        match task_system {
            FlowTaskSystem::Legacy => {
                let outcome = TaskOutcome::Success(expected.clone());
                harness.run_legacy_attempt(flow_id, outcome).await;
            }
            FlowTaskSystem::New => {
                let outcome = TaskPayload::to_success(&TransformResultPayload {
                    old_block_hash: old_head.clone(),
                    new_block_hash: new_head.clone(),
                    num_blocks: increment.num_blocks,
                    num_records: increment.num_records,
                    new_offset_interval: None,
                    new_watermark: increment.updated_watermark,
                })
                .unwrap();
                let task_resource_id = harness.run_attempt(flow_id, outcome).await;
                let task = harness.task(&task_resource_id).await;
                assert_eq!(task.spec().kind(), "Transform");
                assert_eq!(task.headers().account.name, TEST_ACCOUNT);
            }
        }

        assert_eq!(
            harness.flow(flow_id).await.outcome,
            Some(FlowOutcome::Success(expected.clone()))
        );
        let downstream_flow_id = harness.pending_flow_of(&downstream_binding).await;
        let downstream_flow = harness.flow(downstream_flow_id.unwrap()).await;
        assert_matches!(
            downstream_flow.primary_activation_cause(),
            FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                changes: ResourceChanges::NewData(ResourceDataChanges {
                    blocks_added: 1,
                    records_added: 5,
                    new_watermark: None,
                }),
                ..
            })
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const TEST_ACCOUNT: &str = "alice";
const TEST_FLOW_TYPE: &str = "dev.kamu.flow.test.probe";
const TEST_FLOW_SCOPE_ATTRIBUTE_TASK: &str = "task";
const GC_TASK_DURATION: std::time::Duration = std::time::Duration::from_secs(20);

#[oop::extend(BaseTaskServiceHarness, base)]
struct FlowTaskResourcesHarness {
    base: BaseTaskServiceHarness,
}

impl FlowTaskResourcesHarness {
    async fn new(task_system: FlowTaskSystem) -> Self {
        Self::serving(task_system, &["Probe"]).await
    }

    async fn serving(task_system: FlowTaskSystem, task_kinds: &[&'static str]) -> Self {
        let register: fn(&mut CatalogBuilder) = match task_system {
            FlowTaskSystem::Legacy => |b| Self::register_flow_system(b, FlowTaskSystem::Legacy),
            FlowTaskSystem::New => |b| Self::register_flow_system(b, FlowTaskSystem::New),
        };
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            served_task_kinds: task_kinds.to_vec(),
            register_additional_dependencies: Some(register),
            transactional: true,
            fake_time: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        base.ensure_test_account(TEST_ACCOUNT).await;
        Self { base }
    }

    /// The transform flow of one dataset, and the binding of the transform flow
    /// of another that reacts to it
    async fn with_transform_flows(task_system: FlowTaskSystem) -> (Self, FlowID, FlowBinding) {
        let harness = Self::serving(task_system, &["Transform"]).await;
        let input = harness.add_dataset(TEST_ACCOUNT, "input").await.did;
        let downstream = harness.add_dataset(TEST_ACCOUNT, "downstream").await.did;
        harness
            .outbox()
            .post_message(
                MESSAGE_PRODUCER_KAMU_DATASET_DEPENDENCY_GRAPH_SERVICE,
                DatasetDependenciesMessage::updated(&downstream, vec![input.clone()], vec![]),
            )
            .await
            .unwrap();
        harness.settle().await;

        harness.start_flow_agent().await;
        let downstream_binding = transform_dataset_binding(&downstream);
        let reactive_rule = FlowTriggerRule::Reactive(ReactiveRule::empty());
        harness
            .set_trigger_of(
                harness.time_source().now(),
                downstream_binding.clone(),
                reactive_rule,
            )
            .await;
        harness.settle().await;

        let flow_id = harness
            .create_flow_of(transform_dataset_binding(&input), None)
            .await;
        (harness, flow_id, downstream_binding)
    }

    /// The new task system, with a flow that runs a `Task` resource
    async fn with_flow() -> (Self, FlowID) {
        let harness = Self::new(FlowTaskSystem::New).await;
        let flow_id = harness.create_flow(TestFlowTask::Resource).await;
        (harness, flow_id)
    }

    /// [`Self::with_flow`], with the task of the flow admitted into the queue
    async fn with_admitted_task() -> (Self, FlowID, odf::ResourceID) {
        let (harness, flow_id) = Self::with_flow().await;
        let task_resource_id = harness.activate_task_resource(flow_id).await;
        (harness, flow_id, task_resource_id)
    }

    /// [`Self::with_admitted_task`], with the flow agent started, and the
    /// execution of the task if it runs already
    async fn with_task_of_started_agent(is_running: bool) -> (Self, FlowID, Option<TaskExecution>) {
        let (harness, flow_id, task_resource_id) = Self::with_admitted_task().await;
        harness.start_flow_agent().await;
        let maybe_execution = if is_running {
            let execution = harness.claim_task(&task_resource_id).await;
            harness.settle().await;
            Some(execution)
        } else {
            None
        };
        (harness, flow_id, maybe_execution)
    }

    /// [`Self::with_flow`], with a flow that retries once
    async fn with_retried_flow() -> (Self, FlowID) {
        let harness = Self::new(FlowTaskSystem::New).await;
        let flow_id = harness
            .create_flow_with_retries(TestFlowTask::Resource, 1)
            .await;
        (harness, flow_id)
    }

    /// The flow system, where every dataset is updated by a transform and was
    /// up to date when its trigger was set
    fn register_flow_system(b: &mut CatalogBuilder, task_system: FlowTaskSystem) {
        let mut mock_dataset_update_kind_resolver = MockDatasetUpdateKindResolver::new();
        mock_dataset_update_kind_resolver
            .expect_resolve_update_kind()
            .returning(|_| Ok(DatasetUpdateKind::Transform));
        let mut mock_transform_flow_evaluator = MockTransformFlowEvaluator::new();
        mock_transform_flow_evaluator
            .expect_evaluate_transform_status()
            .returning(|_| Ok(TransformStatus::UpToDate));

        b.add_value(FlowAgentActivationConfig::local_default())
            .add_value(FlowSystemEventAgentConfig::local_default())
            .add::<InterruptibleFlowEventStore>()
            .add::<TestFlowController>();
        FlowHarness::register_inmem_flow_system(
            b,
            FlowAgentConfig {
                awaiting_step: Duration::seconds(1),
                mandatory_throttling_period: Duration::minutes(1),
                default_retry_policy_by_flow_type: HashMap::new(),
                task_system,
            },
            mock_dataset_update_kind_resolver,
            mock_transform_flow_evaluator,
        );
    }

    fn flow_event_store(&self) -> Arc<dyn FlowEventStore> {
        self.catalog().get_one().unwrap()
    }

    async fn create_flow(&self, task: TestFlowTask) -> FlowID {
        self.create_flow_with(task, None).await
    }

    /// A flow that retries at once
    async fn create_flow_with_retries(&self, task: TestFlowTask, max_attempts: u32) -> FlowID {
        self.create_flow_with(task, Some(Self::retry_at_once(max_attempts)))
            .await
    }

    fn retry_at_once(max_attempts: u32) -> RetryPolicy {
        RetryPolicy::new(max_attempts, 0, RetryBackoffType::Fixed)
    }

    async fn create_flow_with(
        &self,
        task: TestFlowTask,
        retry_policy: Option<RetryPolicy>,
    ) -> FlowID {
        let scope =
            FlowScope::make_system_scope().add_attribute(TEST_FLOW_SCOPE_ATTRIBUTE_TASK, task);
        self.create_flow_of(FlowBinding::new(TEST_FLOW_TYPE, scope), retry_policy)
            .await
    }

    async fn create_gc_flow(&self, retry_policy: Option<RetryPolicy>) -> FlowID {
        let binding = FlowBinding::new(FLOW_TYPE_SYSTEM_GC, FlowScope::make_system_scope());
        self.create_flow_of(binding, retry_policy).await
    }

    async fn create_flow_of(
        &self,
        binding: FlowBinding,
        retry_policy: Option<RetryPolicy>,
    ) -> FlowID {
        let flow_event_store = self.flow_event_store();
        let flow_id = flow_event_store.new_flow_id().await.unwrap();
        let now = self.time_source().now();
        let mut flow = Flow::new(
            now,
            flow_id,
            binding,
            FlowActivationCause::AutoPolling(FlowActivationCauseAutoPolling {
                activation_time: now,
            }),
            None,
            retry_policy,
        );
        flow.schedule_for_activation(now, now).unwrap();
        flow.save(flow_event_store.as_ref()).await.unwrap();
        flow_id
    }

    /// Activates the flow in a transaction, as the flow agent does. `None` if
    /// the flow failed, as its task was refused
    async fn activate(&self, flow_id: FlowID) -> Result<Option<TaskID>, InternalError> {
        let flow_agent = self.catalog().get_one::<dyn FlowAgentTestDriver>().unwrap();
        let now = self.time_source().now();
        DatabaseTransactionRunner::from(self.catalog().clone())
            .transactional(|catalog| async move {
                flow_agent
                    .mimic_flow_scheduled(&catalog, flow_id, now)
                    .await
            })
            .await
    }

    /// Activates the flow, which gets a task
    async fn activate_task(&self, flow_id: FlowID) -> TaskID {
        self.activate(flow_id).await.unwrap().unwrap()
    }

    /// Activates the flow and has the `Task` resource it runs as admitted
    async fn activate_task_resource(&self, flow_id: FlowID) -> odf::ResourceID {
        self.activate(flow_id).await.unwrap();
        self.settle().await;
        self.flow(flow_id).await.last_task_resource_id.unwrap()
    }

    /// Activates the flow and runs its `Task` resource to the outcome
    async fn run_attempt(
        &self,
        flow_id: FlowID,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> odf::ResourceID {
        let task_resource_id = self.activate_task_resource(flow_id).await;
        self.run_task_resource(&task_resource_id, outcome).await;
        task_resource_id
    }

    async fn run_task_resource(
        &self,
        id: &odf::ResourceID,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) {
        let execution = self.claim_task(id).await;
        self.finish(&execution, outcome).await;
        self.settle().await;
    }

    async fn finish(&self, execution: &TaskExecution, outcome: odf::metadata::tasks::TaskOutcome) {
        execution
            .finish(outcome, OnCancellation::Cancel)
            .await
            .unwrap();
    }

    /// Finishes the task of the flow, and has what follows the flow planned
    async fn finish_flow(&self, flow_id: FlowID, maybe_execution: Option<TaskExecution>) {
        let execution = match maybe_execution {
            Some(execution) => execution,
            None => {
                let task_resource_id = self.flow(flow_id).await.last_task_resource_id.unwrap();
                self.claim_task(&task_resource_id).await
            }
        };
        self.finish(&execution, Self::success()).await;
        self.settle_flow_events().await;
        assert_matches!(
            self.flow(flow_id).await.outcome,
            Some(FlowOutcome::Success(_))
        );
    }

    /// Asks for the flow with a configuration rule of the request
    async fn run_manually_with_rule_at(&self, time: DateTime<Utc>, flow_id: FlowID) -> FlowState {
        let flow_binding = self.flow_binding(flow_id).await;
        let rule = FlowConfigurationRule {
            rule_type: "TestRule".to_string(),
            payload: serde_json::json!({}),
        };
        in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn FlowRunService>()
                .unwrap()
                .run_flow_manually(
                    time,
                    &flow_binding,
                    odf::ResourceOwnerHandle::new_test(TEST_ACCOUNT).did,
                    Some(rule),
                )
                .await
                .unwrap()
        })
        .await
    }

    /// Activates the flow, and reports its legacy task as run to the outcome
    async fn run_legacy_attempt(&self, flow_id: FlowID, outcome: TaskOutcome) -> TaskID {
        let task_id = self.activate_task(flow_id).await;
        let now = self.time_source().now();
        let metadata = TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id.to_string())]);
        for message in [
            TaskProgressMessage::running(now, task_id, metadata.clone()),
            TaskProgressMessage::finished(now, task_id, metadata, outcome),
        ] {
            self.outbox()
                .post_message(MESSAGE_PRODUCER_KAMU_TASK_AGENT, message)
                .await
                .unwrap();
        }
        self.settle().await;
        task_id
    }

    const FAILURE: &str = "Nobody answered the probe";

    fn success() -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::Success(odf::metadata::tasks::TaskOutcomeSuccess {
            entries: BTreeMap::new(),
        })
    }

    /// A transform that added data
    fn transform_success() -> odf::metadata::tasks::TaskOutcome {
        TaskPayload::to_success(&TransformResultPayload {
            old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
            new_block_hash: odf::Multihash::from_digest_sha3_256(b"new"),
            num_blocks: 1,
            num_records: 5,
            new_offset_interval: None,
            new_watermark: None,
        })
        .unwrap()
    }

    fn failure(recoverable: bool) -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
            message: Self::FAILURE.to_string(),
            recoverable,
            error: None,
        })
    }

    /// Delivers the messages a while after they were posted
    async fn settle_later(&self) {
        self.catalog()
            .get_one::<FakeSystemTimeSource>()
            .unwrap()
            .advance(Duration::minutes(5));
        self.settle().await;
    }

    /// Applies a probe without a flow of its own and has it admitted
    async fn apply_probe(&self, non_resource_owner: Option<NonResourceOwner>) -> odf::ResourceID {
        let spec = BaseTaskServiceHarness::probe_spec(serde_json::json!({}));
        let params = ApplyResourceParams {
            non_resource_owner,
            ..self
                .apply_params(BaseTaskServiceHarness::ADMIN, None, None, spec)
                .await
        };
        let decision = self.apply_use_case().apply(params).await.unwrap();
        self.settle().await;
        decision.expect_applied().id
    }

    /// Earlier messages did not stop the consumer: it completes a new flow
    async fn assert_consumer_works(&self) {
        let flow_id = self.create_flow(TestFlowTask::Resource).await;
        self.run_attempt(flow_id, Self::success()).await;
        assert_eq!(self.flow(flow_id).await.status(), FlowStatus::Finished);
    }

    /// Cancels the flow as a user does, and delivers the messages
    async fn cancel_flow(&self, flow_id: FlowID) {
        let now = self.time_source().now();
        in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn FlowRunService>()
                .unwrap()
                .cancel_flow_run(now, flow_id)
                .await
                .unwrap();
        })
        .await;
        self.settle_flow_events().await;
    }

    /// Delivers the messages, then has the event agent handle the flow events,
    /// and delivers what that posts too
    async fn settle_flow_events(&self) {
        self.settle().await;
        self.catalog()
            .get_one::<dyn FlowSystemEventAgent>()
            .unwrap()
            .catchup_remaining_events()
            .await
            .unwrap();
        self.settle().await;
    }

    async fn assert_flow_and_task_cancelled(
        &self,
        flow_id: FlowID,
        task_resource_id: &odf::ResourceID,
    ) {
        self.assert_cancelled(task_resource_id).await;
        assert_eq!(self.flow(flow_id).await.outcome, Some(FlowOutcome::Aborted));
    }

    async fn flow_binding(&self, flow_id: FlowID) -> FlowBinding {
        self.flow(flow_id).await.flow_binding
    }

    async fn pending_flow(&self, flow_id: FlowID) -> Option<FlowID> {
        self.pending_flow_of(&self.flow_binding(flow_id).await)
            .await
    }

    async fn pending_flow_of(&self, binding: &FlowBinding) -> Option<FlowID> {
        self.flow_event_store()
            .try_get_pending_flow(binding)
            .await
            .unwrap()
    }

    /// From then on the agent reacts to changes of triggers
    async fn start_flow_agent(&self) {
        self.catalog()
            .get_one::<FlowAgentImpl>()
            .unwrap()
            .run_initialization()
            .await
            .unwrap();
    }

    async fn remove_scope(&self, flow_id: FlowID) {
        let scope = self.flow_binding(flow_id).await.scope;
        in_committed_transaction(self.catalog(), |catalog| async move {
            let handlers = catalog
                .get::<dill::AllOf<dyn FlowScopeRemovalHandler>>()
                .unwrap();
            for handler in handlers {
                handler.handle_flow_scope_removal(&scope).await.unwrap();
            }
        })
        .await;
    }

    fn flow_trigger_service(&self) -> Arc<dyn FlowTriggerService> {
        self.catalog().get_one().unwrap()
    }

    async fn set_schedule(&self, flow_id: FlowID) {
        let schedule = Duration::days(1).into();
        self.set_trigger(flow_id, FlowTriggerRule::Schedule(schedule))
            .await;
    }

    async fn set_trigger(&self, flow_id: FlowID, rule: FlowTriggerRule) {
        self.set_trigger_at(self.time_source().now(), flow_id, rule)
            .await;
    }

    async fn set_trigger_at(&self, time: DateTime<Utc>, flow_id: FlowID, rule: FlowTriggerRule) {
        self.set_trigger_of(time, self.flow_binding(flow_id).await, rule)
            .await;
    }

    async fn set_trigger_of(
        &self,
        time: DateTime<Utc>,
        binding: FlowBinding,
        rule: FlowTriggerRule,
    ) {
        self.flow_trigger_service()
            .set_trigger(time, binding, rule, FlowTriggerStopPolicy::default())
            .await
            .unwrap();
    }

    async fn pause_trigger(&self, flow_id: FlowID) {
        self.flow_trigger_service()
            .pause_flow_trigger(self.time_source().now(), &self.flow_binding(flow_id).await)
            .await
            .unwrap();
    }

    async fn trigger_status(&self, flow_id: FlowID) -> FlowTriggerStatus {
        self.flow_trigger_service()
            .find_trigger(&self.flow_binding(flow_id).await)
            .await
            .unwrap()
            .unwrap()
            .status
    }

    async fn purge(&self, id: odf::ResourceID) {
        in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn ResourceRepository>()
                .unwrap()
                .purge_resources(&[id])
                .await
                .unwrap();
        })
        .await;
    }

    /// Hands every status message of the task, posted so far, to the consumer
    async fn deliver_status_messages(&self, task_resource_id: &odf::ResourceID) {
        let consumer = self.catalog().get_one::<FlowTaskMessageConsumer>().unwrap();
        let messages = self
            .catalog()
            .get_one::<dyn OutboxMessageBridge>()
            .unwrap()
            .get_messages_by_producer(
                self.catalog(),
                ResourceLifecycleMessage::PRODUCER_NAME,
                OutboxMessageBoundary::default(),
                usize::MAX,
            )
            .await
            .unwrap();
        for message in messages {
            let message = serde_json::from_value(message.content_json).unwrap();
            if let ResourceLifecycleMessage::StatusUpdated(updated) = &message
                && updated.resource.id == *task_resource_id
            {
                consumer
                    .consume_message(self.catalog(), &message)
                    .await
                    .unwrap();
            }
        }
    }

    fn change_flow_before_its_next_save(&self) {
        self.catalog()
            .get_one::<InterruptibleFlowEventStore>()
            .unwrap()
            .interrupt_next_save
            .store(true, Ordering::SeqCst);
    }

    fn change_flow_before_its_next_save_of(&self, flow_id: FlowID) {
        *self
            .catalog()
            .get_one::<InterruptibleFlowEventStore>()
            .unwrap()
            .interrupt_next_save_of
            .lock()
            .unwrap() = Some(flow_id);
    }

    async fn flow(&self, flow_id: FlowID) -> FlowState {
        Flow::load(flow_id, self.flow_event_store().as_ref())
            .await
            .unwrap()
            .into()
    }

    async fn flow_events(&self, flow_id: FlowID) -> Vec<FlowEvent> {
        self.flow_event_store()
            .get_events(&flow_id, GetEventsOpts::default())
            .map_ok(|(_, event)| event)
            .try_collect()
            .await
            .unwrap()
    }

    async fn flow_event_names(&self, flow_id: FlowID) -> Vec<&'static str> {
        self.flow_events(flow_id)
            .await
            .iter()
            .map(FlowEvent::typename)
            .collect()
    }

    /// Flows due for activation at any time
    async fn flows_due_for_activation(&self) -> Vec<DueFlowActivation> {
        self.flow_event_store()
            .get_flows_due_for_activation(DateTime::<Utc>::MAX_UTC, None, 100)
            .await
            .unwrap()
    }

    async fn scheduled_task(&self, flow_id: FlowID) -> Option<FlowEventTaskScheduled> {
        self.flow_events(flow_id)
            .await
            .into_iter()
            .find_map(|event| {
                if let FlowEvent::TaskScheduled(event) = event {
                    Some(event)
                } else {
                    None
                }
            })
    }

    async fn flow_resource_id(&self, flow_id: FlowID) -> odf::ResourceID {
        self.flow_event_store()
            .find_resource_id_of_flow(flow_id)
            .await
            .unwrap()
            .unwrap()
    }

    async fn is_legacy_task(&self, task_id: TaskID) -> bool {
        self.legacy_task(task_id).await.is_some()
    }

    async fn legacy_task(&self, task_id: TaskID) -> Option<TaskState> {
        let task_scheduler = self.catalog().get_one::<dyn TaskScheduler>().unwrap();
        match task_scheduler.get_task(task_id).await {
            Ok(task) => Some(task),
            Err(GetTaskError::NotFound(_)) => None,
            Err(err @ GetTaskError::Internal(_)) => panic!("{err:?}"),
        }
    }

    fn count_succeeded_flows(&self) -> u64 {
        self.catalog()
            .get_one::<FlowCompletionMetrics>()
            .unwrap()
            .flow_duration_seconds
            .with_label_values(&[TEST_FLOW_TYPE, "success"])
            .get_sample_count()
    }

    async fn count_task_resources(&self) -> usize {
        self.resource_repo()
            .count_search_resource_handles(
                &odf::ResourceOwnerHandle::new_test(TEST_ACCOUNT).did,
                &ResourceScope::any_type(),
                ResourceVisibility::IncludeDeleted,
                &ResourceSearchFilter::default(),
            )
            .await
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the test controller builds for a flow, kept in the scope of the flow
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
enum TestFlowTask {
    LegacyOnly,
    Resource,
    /// The first attempt is a legacy task
    ResourceOnRetry,
    RejectedResource,
    /// A success whose result the controller cannot read
    UndecodableResult,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn FlowController)]
#[meta(FlowControllerMeta {
    flow_type: TEST_FLOW_TYPE,
})]
struct TestFlowController {}

impl TestFlowController {
    fn probe_task(concurrency_key: Option<&str>) -> FlowTaskRequest {
        let spec = BaseTaskServiceHarness::probe_spec(
            serde_json::json!({ "concurrencyKey": concurrency_key }),
        );
        FlowTaskRequest {
            account: odf::ResourceOwnerHandle::new_test(TEST_ACCOUNT),
            spec: serde_json::from_value(spec).unwrap(),
        }
    }

    fn task_of(flow: &FlowState) -> Result<TestFlowTask, InternalError> {
        let task = flow
            .flow_binding
            .scope
            .get_attribute(TEST_FLOW_SCOPE_ATTRIBUTE_TASK)
            .unwrap();
        serde_json::from_value(task.clone()).int_err()
    }
}

#[async_trait::async_trait]
impl FlowController for TestFlowController {
    fn flow_type(&self) -> &'static str {
        TEST_FLOW_TYPE
    }

    async fn build_task_logical_plan(&self, _: &FlowState) -> Result<LogicalPlan, InternalError> {
        Ok(LogicalPlanProbe {
            dataset_id: None,
            busy_time: None,
            end_with_outcome: None,
            fail_planning_with: None,
        }
        .into_logical_plan())
    }

    async fn build_task_request(
        &self,
        flow: &FlowState,
    ) -> Result<Option<FlowTaskRequest>, InternalError> {
        Ok(match Self::task_of(flow)? {
            TestFlowTask::LegacyOnly => None,
            TestFlowTask::ResourceOnRetry if flow.task_ids.is_empty() => None,
            TestFlowTask::Resource
            | TestFlowTask::ResourceOnRetry
            | TestFlowTask::UndecodableResult => Some(Self::probe_task(None)),
            TestFlowTask::RejectedResource => {
                let too_long_key = "k".repeat(ProbeParams::MAX_CONCURRENCY_KEY_CHARS + 1);
                Some(Self::probe_task(Some(&too_long_key)))
            }
        })
    }

    /// The default conversion, but for the success of a
    /// [`TestFlowTask::UndecodableResult`], read as the result of a transform
    async fn map_task_outcome(
        &self,
        flow: &FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<TaskOutcome, InternalError> {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        Ok(match outcome {
            Outcome::Success(success) => match Self::task_of(flow)? {
                TestFlowTask::UndecodableResult => {
                    TaskPayload::from_success::<TransformResultPayload>(success).int_err()?;
                    TaskOutcome::Success(TaskResult::empty())
                }
                TestFlowTask::LegacyOnly
                | TestFlowTask::Resource
                | TestFlowTask::ResourceOnRetry
                | TestFlowTask::RejectedResource => TaskOutcome::Success(TaskResult::empty()),
            },
            Outcome::NoOp(_) => TaskOutcome::Success(TaskResult::empty()),
            Outcome::Failed(failed) => TaskOutcome::Failed(failed.into()),
            Outcome::Cancelled(_) => TaskOutcome::Cancelled,
        })
    }

    async fn propagate_success(
        &self,
        _: &FlowState,
        _: &TaskResult,
        _: DateTime<Utc>,
    ) -> Result<(), SaveError> {
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An in-memory event store that lets another writer change a flow between its
/// loading and its saving
struct InterruptibleFlowEventStore {
    inner: InMemoryFlowEventStore,
    interrupt_next_save: AtomicBool,
    interrupt_next_save_of: Mutex<Option<FlowID>>,
}

#[component]
#[interface(dyn FlowEventStore)]
#[scope(Singleton)]
impl InterruptibleFlowEventStore {
    fn new(
        flow_system_event_bridge: Arc<InMemoryFlowSystemEventBridge>,
        wakeup_hub: Arc<InMemoryWakeupHub>,
    ) -> Self {
        Self {
            inner: InMemoryFlowEventStore::new(flow_system_event_bridge, wakeup_hub),
            interrupt_next_save: AtomicBool::new(false),
            interrupt_next_save_of: Mutex::new(None),
        }
    }

    /// Whether this save of the flow is the one to interrupt; asking again
    /// says no
    fn take_interruption(&self, flow_id: FlowID) -> bool {
        let mut interrupt_next_save_of = self.interrupt_next_save_of.lock().unwrap();
        if *interrupt_next_save_of == Some(flow_id) {
            *interrupt_next_save_of = None;
            return true;
        }
        self.interrupt_next_save.swap(false, Ordering::SeqCst)
    }

    async fn add_activation_cause(&self, flow_id: FlowID) {
        let mut flow = Flow::load(flow_id, &self.inner).await.unwrap();
        let now = Utc::now();
        let cause = FlowActivationCause::Manual(FlowActivationCauseManual {
            activation_time: now,
            initiator_account_id: odf::AccountID::new_seeded_ed25519(b"another"),
        });
        assert!(flow.add_activation_cause_if_unique(now, cause).unwrap());
        flow.save(&self.inner).await.unwrap();
    }
}

#[async_trait::async_trait]
impl EventStore<FlowState> for InterruptibleFlowEventStore {
    async fn total_events_stored(&self) -> Result<usize, InternalError> {
        self.inner.total_events_stored().await
    }

    fn get_all_events(&self, opts: GetEventsOpts) -> EventStream<'_, FlowEvent> {
        self.inner.get_all_events(opts)
    }

    fn get_events(&self, query: &FlowID, opts: GetEventsOpts) -> EventStream<'_, FlowEvent> {
        self.inner.get_events(query, opts)
    }

    async fn save_events(
        &self,
        query: &FlowID,
        maybe_prev_stored_event_id: Option<EventID>,
        events: Vec<FlowEvent>,
    ) -> Result<EventID, SaveEventsError> {
        if self.take_interruption(*query) {
            self.add_activation_cause(*query).await;
        }
        self.inner
            .save_events(query, maybe_prev_stored_event_id, events)
            .await
    }
}

/// Only the lookups the tests need
#[async_trait::async_trait]
impl FlowEventStore for InterruptibleFlowEventStore {
    async fn new_flow_id(&self) -> Result<FlowID, InternalError> {
        self.inner.new_flow_id().await
    }

    async fn find_resource_id_of_flow(
        &self,
        flow_id: FlowID,
    ) -> Result<Option<odf::ResourceID>, InternalError> {
        self.inner.find_resource_id_of_flow(flow_id).await
    }

    async fn find_flow_by_resource_id(
        &self,
        resource_id: &odf::ResourceID,
    ) -> Result<Option<FlowID>, InternalError> {
        self.inner.find_flow_by_resource_id(resource_id).await
    }

    async fn try_get_pending_flow(
        &self,
        flow_binding: &FlowBinding,
    ) -> Result<Option<FlowID>, InternalError> {
        self.inner.try_get_pending_flow(flow_binding).await
    }

    async fn try_get_all_scope_pending_flows(
        &self,
        flow_scope: &FlowScope,
    ) -> Result<Vec<FlowID>, InternalError> {
        self.inner.try_get_all_scope_pending_flows(flow_scope).await
    }

    async fn nearest_flow_activation_moment(&self) -> Result<Option<DateTime<Utc>>, InternalError> {
        unimplemented!()
    }

    async fn get_flows_due_for_activation(
        &self,
        up_to: DateTime<Utc>,
        after: Option<DueFlowActivation>,
        limit: usize,
    ) -> Result<Vec<DueFlowActivation>, InternalError> {
        self.inner
            .get_flows_due_for_activation(up_to, after, limit)
            .await
    }

    fn get_all_flow_ids_matching_scope_query(
        &self,
        _: FlowScopeQuery,
        _: &FlowFilters,
        _: &FlowOrder,
        _: PaginationOpts,
    ) -> FlowIDStream<'_> {
        unimplemented!()
    }

    async fn get_count_flows_matching_scope_query(
        &self,
        _: &FlowScopeQuery,
        _: &FlowFilters,
    ) -> Result<usize, InternalError> {
        unimplemented!()
    }

    fn list_scoped_flow_initiators(&self, _: FlowScopeQuery) -> InitiatorIDStream<'_> {
        unimplemented!()
    }

    async fn list_flow_scopes_matching_scope_query(
        &self,
        _: FlowScopeQuery,
    ) -> Result<Vec<FlowScope>, InternalError> {
        unimplemented!()
    }

    fn get_all_flow_ids(
        &self,
        filters: &FlowFilters,
        order: &FlowOrder,
        pagination: PaginationOpts,
    ) -> FlowIDStream<'_> {
        self.inner.get_all_flow_ids(filters, order, pagination)
    }

    async fn get_count_all_flows(&self, filters: &FlowFilters) -> Result<usize, InternalError> {
        self.inner.get_count_all_flows(filters).await
    }

    fn get_stream(&self, flow_ids: Vec<FlowID>) -> FlowStateStream<'_> {
        self.inner.get_stream(flow_ids)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
