// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use database_common::DatabaseTransactionRunner;
use dill::{Catalog, CatalogBuilder, component, interface, meta};
use futures::TryStreamExt;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_flow_system::*;
use kamu_flow_system_inmem::{
    InMemoryFlowActivationWakeupSource,
    InMemoryFlowEventStore,
    InMemoryFlowSystemEventBridge,
};
use kamu_flow_system_services::register_dependencies;
use kamu_resources::{
    CreationOrigin,
    CreationProvenance,
    DeclarativeResourceState,
    ResourceScope,
    ResourceSearchFilter,
    ResourceVisibility,
};
use kamu_task_system::{
    GetTaskError,
    KamuTaskKind,
    LogicalPlan,
    LogicalPlanProbe,
    ProbeParams,
    TaskID,
    TaskResult,
    TaskScheduler,
};
use kamu_task_system_inmem::{InMemoryTaskEventStore, InMemoryTaskQueueWakeupSource};
use kamu_task_system_services::TaskSchedulerImpl;
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use pretty_assertions::assert_eq;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_new_task_system_runs_a_supported_flow_as_a_task_resource() {
    let harness = FlowTaskServiceHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness.create_flow(TestFlowTask::Resource).await;

    let task_id = harness.activate(flow_id).await.unwrap();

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
    let harness = FlowTaskServiceHarness::new(FlowTaskSystem::New).await;
    let resource_flow_id = harness.create_flow(TestFlowTask::Resource).await;
    let legacy_flow_id = harness.create_flow(TestFlowTask::LegacyOnly).await;

    let first_task_id = harness.activate(legacy_flow_id).await.unwrap();
    let second_task_id = harness.activate(resource_flow_id).await.unwrap();

    assert_ne!(first_task_id, second_task_id);
    assert!(harness.is_legacy_task(first_task_id).await);
    assert!(!harness.is_legacy_task(second_task_id).await);

    let scheduled = harness.scheduled_task(legacy_flow_id).await.unwrap();
    assert_eq!(scheduled.task_resource_id, None);
    assert_eq!(harness.count_task_resources().await, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_legacy_task_system_runs_a_supported_flow_as_a_legacy_task() {
    let harness = FlowTaskServiceHarness::new(FlowTaskSystem::Legacy).await;
    let flow_id = harness.create_flow(TestFlowTask::Resource).await;

    let task_id = harness.activate(flow_id).await.unwrap();

    assert!(harness.is_legacy_task(task_id).await);
    let scheduled = harness.scheduled_task(flow_id).await.unwrap();
    assert_eq!(scheduled.task_resource_id, None);
    assert_eq!(harness.count_task_resources().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_rejected_task_resource_fails_the_activation() {
    let harness = FlowTaskServiceHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness.create_flow(TestFlowTask::RejectedResource).await;

    let err = harness.activate(flow_id).await.unwrap_err();

    let message = format!("{err:?}");
    assert!(
        message.contains(&format!("Task of flow {flow_id} was rejected")),
        "{message}"
    );
    assert_matches!(harness.scheduled_task(flow_id).await, None);
    assert_eq!(harness.count_task_resources().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_concurrent_change_of_the_flow_leaves_no_task_resource() {
    let harness = FlowTaskServiceHarness::new(FlowTaskSystem::New).await;
    let flow_id = harness
        .create_flow(TestFlowTask::ResourceWhileFlowChanges)
        .await;

    let err = harness.activate(flow_id).await.unwrap_err();

    let message = format!("{err:?}");
    assert!(message.contains("ConcurrentModification"), "{message}");
    assert_matches!(harness.scheduled_task(flow_id).await, None);
    assert_eq!(harness.count_task_resources().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const TEST_ACCOUNT: &str = "alice";
const TEST_FLOW_TYPE: &str = "dev.kamu.flow.test.probe";
const TEST_FLOW_SCOPE_ATTRIBUTE_TASK: &str = "task";

#[oop::extend(BaseTaskServiceHarness, base)]
struct FlowTaskServiceHarness {
    base: BaseTaskServiceHarness,
    catalog: Catalog,
}

impl FlowTaskServiceHarness {
    async fn new(task_system: FlowTaskSystem) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            served_task_kinds: vec!["Probe"],
            transactional: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        base.ensure_test_account(TEST_ACCOUNT).await;

        let mut b = CatalogBuilder::new_chained(base.catalog());
        b.add_value(FlowAgentConfig {
            awaiting_step: Duration::seconds(1),
            mandatory_throttling_period: Duration::minutes(1),
            default_retry_policy_by_flow_type: HashMap::new(),
            task_system,
        })
        .add_value(FlowAgentActivationConfig::local_default())
        .add::<InMemoryFlowEventStore>()
        .add::<InMemoryFlowSystemEventBridge>()
        .add::<InMemoryFlowActivationWakeupSource>()
        .add::<InMemoryTaskEventStore>()
        .add::<InMemoryTaskQueueWakeupSource>()
        .add::<TaskSchedulerImpl>()
        .add::<TestFlowController>();
        register_dependencies(&mut b);

        let catalog = b.build();
        Self { base, catalog }
    }

    fn flow_event_store(&self) -> Arc<dyn FlowEventStore> {
        self.catalog.get_one().unwrap()
    }

    async fn create_flow(&self, task: TestFlowTask) -> FlowID {
        let flow_event_store = self.flow_event_store();
        let flow_id = flow_event_store.new_flow_id().await.unwrap();
        let now = Utc::now();
        let mut flow = Flow::new(
            now,
            flow_id,
            FlowBinding::new(
                TEST_FLOW_TYPE,
                FlowScope::make_system_scope().add_attribute(TEST_FLOW_SCOPE_ATTRIBUTE_TASK, task),
            ),
            FlowActivationCause::AutoPolling(FlowActivationCauseAutoPolling {
                activation_time: now,
            }),
            None,
            None,
        );
        flow.schedule_for_activation(now, now).unwrap();
        flow.save(flow_event_store.as_ref()).await.unwrap();
        flow_id
    }

    /// Activates the flow in a transaction, as the flow agent does
    async fn activate(&self, flow_id: FlowID) -> Result<TaskID, InternalError> {
        let flow_agent = self.catalog.get_one::<dyn FlowAgentTestDriver>().unwrap();
        DatabaseTransactionRunner::from(self.catalog.clone())
            .transactional(|catalog| async move {
                flow_agent
                    .mimic_flow_scheduled(&catalog, flow_id, Utc::now())
                    .await
            })
            .await
    }

    async fn scheduled_task(&self, flow_id: FlowID) -> Option<FlowEventTaskScheduled> {
        let events: Vec<_> = self
            .flow_event_store()
            .get_events(&flow_id, GetEventsOpts::default())
            .try_collect()
            .await
            .unwrap();
        events.into_iter().find_map(|(_, event)| {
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
        let task_scheduler = self.catalog.get_one::<dyn TaskScheduler>().unwrap();
        match task_scheduler.get_task(task_id).await {
            Ok(_) => true,
            Err(GetTaskError::NotFound(_)) => false,
            Err(err @ GetTaskError::Internal(_)) => panic!("{err:?}"),
        }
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
    RejectedResource,
    /// The flow changes after the activation has loaded it
    ResourceWhileFlowChanges,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn FlowController)]
#[meta(FlowControllerMeta {
    flow_type: TEST_FLOW_TYPE,
})]
struct TestFlowController {
    flow_event_store: Arc<dyn FlowEventStore>,
}

impl TestFlowController {
    fn probe_task(concurrency_key: Option<&str>) -> FlowTaskResource {
        let spec = BaseTaskServiceHarness::probe_spec(
            serde_json::json!({ "concurrencyKey": concurrency_key }),
        );
        FlowTaskResource {
            account: odf::ResourceOwnerHandle::new_test(TEST_ACCOUNT),
            spec: serde_json::from_value(spec).unwrap(),
        }
    }

    async fn change_flow(&self, flow_id: FlowID) -> Result<(), InternalError> {
        let mut flow = Flow::load(flow_id, self.flow_event_store.as_ref())
            .await
            .int_err()?;
        flow.schedule_for_activation(Utc::now(), Utc::now())
            .int_err()?;
        flow.save(self.flow_event_store.as_ref()).await.int_err()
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

    async fn build_task_resource(
        &self,
        flow: &FlowState,
    ) -> Result<Option<FlowTaskResource>, InternalError> {
        let task = flow
            .flow_binding
            .scope
            .get_attribute(TEST_FLOW_SCOPE_ATTRIBUTE_TASK)
            .unwrap();
        Ok(match serde_json::from_value(task.clone()).int_err()? {
            TestFlowTask::LegacyOnly => None,
            TestFlowTask::Resource => Some(Self::probe_task(None)),
            TestFlowTask::RejectedResource => {
                let too_long_key = "k".repeat(ProbeParams::MAX_CONCURRENCY_KEY_CHARS + 1);
                Some(Self::probe_task(Some(&too_long_key)))
            }
            TestFlowTask::ResourceWhileFlowChanges => {
                self.change_flow(flow.flow_id).await?;
                Some(Self::probe_task(None))
            }
        })
    }

    async fn propagate_success(
        &self,
        _: &FlowState,
        _: &TaskResult,
        _: DateTime<Utc>,
    ) -> Result<(), InternalError> {
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
