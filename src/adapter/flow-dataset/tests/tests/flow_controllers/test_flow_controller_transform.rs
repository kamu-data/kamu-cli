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
use kamu_accounts::TEST_ACCOUNT_ID;
use kamu_adapter_flow_dataset::*;
use kamu_adapter_task_dataset::{
    DatasetRefMovedError,
    HeadMoved,
    InputDatasetCompacted,
    InputDatasetCompactedError,
    LogicalPlanDatasetUpdate,
    TaskErrorDatasetCommit,
    TaskErrorDatasetUpdate,
    TaskResultDatasetUpdate,
    TransformResultPayload,
};
use kamu_core::{
    AmbiguousPullSourceError,
    DatasetUpdateKind,
    DatasetUpdateKindResolver,
    MockDatasetUpdateKindResolver,
    PullResultUpToDate,
    ResolveDatasetUpdateKindError,
};
use kamu_datasets::DatasetEntry;
use kamu_datasets_services::testing::FakeDatasetEntryService;
use kamu_flow_system::*;
use kamu_flow_system_inmem::*;
use kamu_task_system::{
    LogicalPlan,
    TaskError,
    TaskErrorPayload,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpecInput,
};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use odf::dataset::MetadataChainIncrementInterval;
use serde_json::json;
use time_source::SystemTimeSourceDefault;
use wakeup_listener::WakeupListenerMetrics;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_register_sensor() {
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let mut mock_flow_sensor_dispatcher = MockFlowSensorDispatcher::with_register_sensor_for_scope(
        FlowScopeDataset::make_scope(&foo_dataset_id),
    );
    mock_flow_sensor_dispatcher
        .expect_find_sensor()
        .times(1)
        .returning(|_| None);

    let harness = FlowControllerTransformHarness::with_overrides(mock_flow_sensor_dispatcher);

    let transform_binding = transform_dataset_binding(&foo_dataset_id);

    harness
        .controller
        .ensure_flow_sensor(
            &transform_binding,
            FlowSensorActivation::CatchUp(Utc::now()),
            ReactiveRule::empty(),
        )
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_logical_plan() {
    let harness = FlowControllerTransformHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let transform_flow = harness
        .make_transform_flow(FlowID::new(1), &foo_dataset_id)
        .await;

    let logical_plan = harness.build_task_logical_plan(&transform_flow).await;
    pretty_assertions::assert_eq!(
        logical_plan,
        LogicalPlan {
            plan_type: LogicalPlanDatasetUpdate::TYPE_ID.to_string(),
            payload: json!({
                "dataset_id": foo_dataset_id.to_string(),
                "fetch_uncacheable": false,
            }),
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_propagate_success_up_to_date_causes_no_interaction() {
    let harness = FlowControllerTransformHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let transform_flow = harness
        .make_transform_flow(FlowID::new(1), &foo_dataset_id)
        .await;

    harness
        .propagate_success(
            &transform_flow,
            TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::Transform),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_propagate_success_updated_notifies_dispatcher() {
    const FLOW_ID: u64 = 1;
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

    let mock_flow_sensor_dispatcher =
        MockFlowSensorDispatcher::with_dispatch_for_resource_update_cause(
            transform_dataset_binding(&foo_dataset_id),
            FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                changes: ResourceChanges::NewData(ResourceDataChanges {
                    blocks_added: 1,
                    records_added: 5,
                    new_watermark: None,
                }),
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                details: json!({
                    "dataset_id": foo_dataset_id.to_string(),
                    "new_head": new_head.to_string(),
                    "old_head_maybe": null,
                    "source": {
                        "UpstreamFlow": {
                            "flow_id": FLOW_ID,
                            "flow_type": FLOW_TYPE_DATASET_TRANSFORM,
                            "maybe_flow_config_snapshot": null,
                        }
                    }
                }),
            },
        );

    let harness = FlowControllerTransformHarness::with_overrides(mock_flow_sensor_dispatcher);

    let transform_flow = harness
        .make_transform_flow(FlowID::new(FLOW_ID), &foo_dataset_id)
        .await;

    harness
        .propagate_success(
            &transform_flow,
            TaskResultDatasetUpdate::Updated {
                old_head: None,
                new_head,
                has_more: false,
                increment: MetadataChainIncrementInterval {
                    num_blocks: 1,
                    num_records: 5,
                    updated_watermark: None,
                },
            },
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_task_resource_belongs_to_the_owner_of_the_dataset() {
    let harness =
        FlowControllerTransformHarness::with_update_kind(|| Ok(DatasetUpdateKind::Transform));
    let dataset_id = harness.add_derivative("alice", "foo");
    let flow = harness
        .make_transform_flow(FlowID::new(1), &dataset_id)
        .await;

    let task = harness.build_task_resource(&flow).await.unwrap();

    pretty_assertions::assert_eq!(task.account, odf::ResourceOwnerHandle::new_test("alice"));
    let TaskResourceSpecInput::Canonical(spec) = task.spec else {
        panic!("The spec is not canonical: {:?}", task.spec);
    };
    assert_eq!(spec.kind(), "Transform");
    let target = spec.target().unwrap();
    assert_eq!(target.did, dataset_id);
    assert_eq!(target.account, task.account);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_flow_of_a_synced_dataset_stays_in_the_legacy_task_system() {
    for resolve in [
        || {
            Ok(DatasetUpdateKind::SyncFrom {
                remote_ref: "remote/foo".parse().unwrap(),
            })
        },
        || {
            Err(ResolveDatasetUpdateKindError::AmbiguousSource(
                AmbiguousPullSourceError,
            ))
        },
    ] {
        let harness = FlowControllerTransformHarness::with_update_kind(resolve);
        let dataset_id = harness.add_derivative("alice", "foo");
        let flow = harness
            .make_transform_flow(FlowID::new(1), &dataset_id)
            .await;

        assert!(harness.build_task_resource(&flow).await.is_none());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_flow_of_a_deleted_dataset_stays_in_the_legacy_task_system() {
    let harness = FlowControllerTransformHarness::new();
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"deleted");
    let flow = harness
        .make_transform_flow(FlowID::new(1), &dataset_id)
        .await;

    assert!(harness.build_task_resource(&flow).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_task_outcomes_are_recorded_as_those_of_legacy_tasks() {
    use odf::metadata::tasks as t;

    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let input_id = odf::DatasetID::new_seeded_ed25519(b"input");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new");
    let watermark = Utc::now();

    let cases = [
        (
            TaskPayload::to_success(&TransformResultPayload {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
                num_blocks: 1,
                num_records: 5,
                new_offset_interval: Some(odf::metadata::OffsetInterval { start: 0, end: 4 }),
                new_watermark: Some(watermark),
            })
            .unwrap(),
            TaskOutcome::Success(
                TaskResultDatasetUpdate::Updated {
                    old_head: Some(old_head.clone()),
                    new_head: new_head.clone(),
                    has_more: false,
                    increment: MetadataChainIncrementInterval {
                        num_blocks: 1,
                        num_records: 5,
                        updated_watermark: Some(watermark),
                    },
                }
                .into_task_result(),
            ),
        ),
        (
            t::TaskOutcome::NoOp(t::TaskOutcomeNoOp {}),
            TaskOutcome::Success(
                TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::Transform).into_task_result(),
            ),
        ),
        (
            FlowControllerTransformHarness::failed(
                false,
                Some(
                    InputDatasetCompacted::new(input_id.clone())
                        .to_task_error()
                        .unwrap(),
                ),
            ),
            TaskOutcome::Failed(
                TaskErrorDatasetUpdate::InputDatasetCompacted(InputDatasetCompactedError {
                    dataset_id: input_id,
                })
                .into_task_error(),
            ),
        ),
        (
            FlowControllerTransformHarness::failed(
                true,
                Some(
                    HeadMoved {
                        expected_head: Some(old_head.clone()),
                        actual_head: Some(new_head.clone()),
                    }
                    .to_task_error()
                    .unwrap(),
                ),
            ),
            TaskOutcome::Failed(
                TaskErrorDatasetCommit::RefMoved(DatasetRefMovedError {
                    dataset_id: dataset_id.clone(),
                    block_ref: odf::BlockRef::Head,
                    expected_block_hash: Some(old_head),
                    actual_block_hash: Some(new_head),
                })
                .into_task_error(),
            ),
        ),
        (
            FlowControllerTransformHarness::failed(true, None),
            TaskOutcome::Failed(TaskError::general("The engine failed", true)),
        ),
        (
            t::TaskOutcome::Cancelled(t::TaskOutcomeCancelled {}),
            TaskOutcome::Cancelled,
        ),
    ];

    let harness = FlowControllerTransformHarness::new();
    let flow = harness
        .make_transform_flow(FlowID::new(1), &dataset_id)
        .await;
    for (outcome, expected) in cases {
        pretty_assertions::assert_eq!(
            harness.controller.map_task_outcome(&flow, outcome).unwrap(),
            expected
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct FlowControllerTransformHarness {
    controller: Arc<FlowControllerTransform>,
    dataset_entry_service: Arc<FakeDatasetEntryService>,
    flow_event_store: Arc<dyn FlowEventStore>,
}

impl FlowControllerTransformHarness {
    fn new() -> Self {
        Self::with_overrides(MockFlowSensorDispatcher::new())
    }

    fn with_overrides(mock_flow_sensor_dispatcher: MockFlowSensorDispatcher) -> Self {
        Self::build(
            mock_flow_sensor_dispatcher,
            MockDatasetUpdateKindResolver::new(),
        )
    }

    fn with_update_kind(
        resolve: fn() -> Result<DatasetUpdateKind, ResolveDatasetUpdateKindError>,
    ) -> Self {
        let mut mock_dataset_update_kind_resolver = MockDatasetUpdateKindResolver::new();
        mock_dataset_update_kind_resolver
            .expect_resolve_update_kind()
            .times(1)
            .returning(move |_| resolve());
        Self::build(
            MockFlowSensorDispatcher::new(),
            mock_dataset_update_kind_resolver,
        )
    }

    fn build(
        mock_flow_sensor_dispatcher: MockFlowSensorDispatcher,
        mock_dataset_update_kind_resolver: MockDatasetUpdateKindResolver,
    ) -> Self {
        let mut b = dill::CatalogBuilder::new();
        b.add::<FlowControllerTransform>()
            .add::<InMemoryFlowEventStore>()
            .add::<InMemoryFlowSystemEventBridge>()
            .add::<InMemoryWakeupHub>()
            .add::<WakeupListenerMetrics>()
            .add_value(mock_flow_sensor_dispatcher)
            .bind::<dyn FlowSensorDispatcher, MockFlowSensorDispatcher>()
            .add_value(mock_dataset_update_kind_resolver)
            .bind::<dyn DatasetUpdateKindResolver, MockDatasetUpdateKindResolver>()
            .add::<FakeDatasetEntryService>()
            .add::<SystemTimeSourceDefault>();

        let catalog = b.build();
        Self {
            controller: catalog.get_one().unwrap(),
            dataset_entry_service: catalog.get_one().unwrap(),
            flow_event_store: catalog.get_one().unwrap(),
        }
    }

    fn add_derivative(&self, owner: &str, name: &str) -> odf::DatasetID {
        let dataset_id = odf::DatasetID::new_seeded_ed25519(name.as_bytes());
        let owner = odf::ResourceOwnerHandle::new_test(owner);
        self.dataset_entry_service.add_entry(DatasetEntry::new(
            dataset_id.clone(),
            DatasetEntry::generate_resource_id(),
            owner.did,
            owner.name,
            odf::DatasetName::new_unchecked(name),
            Utc::now(),
            odf::DatasetKind::Derivative,
        ));
        dataset_id
    }

    fn failed(
        recoverable: bool,
        error: Option<odf::metadata::tasks::TaskError>,
    ) -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
            message: "The engine failed".to_string(),
            recoverable,
            error,
        })
    }

    async fn make_transform_flow(&self, flow_id: FlowID, dataset_id: &odf::DatasetID) -> FlowState {
        let mut flow = Flow::new(
            Utc::now(),
            flow_id,
            transform_dataset_binding(dataset_id),
            FlowActivationCause::Manual(FlowActivationCauseManual {
                activation_time: Utc::now(),
                initiator_account_id: TEST_ACCOUNT_ID.clone(),
            }),
            None,
            None,
        );
        flow.save(self.flow_event_store.as_ref()).await.unwrap();
        flow.into()
    }

    async fn build_task_resource(&self, flow_state: &FlowState) -> Option<FlowTaskResource> {
        self.controller
            .build_task_resource(flow_state)
            .await
            .unwrap()
    }

    async fn build_task_logical_plan(&self, flow_state: &FlowState) -> LogicalPlan {
        self.controller
            .build_task_logical_plan(flow_state)
            .await
            .unwrap()
    }

    async fn propagate_success(&self, flow_state: &FlowState, update: TaskResultDatasetUpdate) {
        self.controller
            .propagate_success(flow_state, &update.into_task_result(), Utc::now())
            .await
            .unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
