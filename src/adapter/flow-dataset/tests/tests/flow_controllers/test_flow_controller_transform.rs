// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::Utc;
use kamu_adapter_flow_dataset::*;
use kamu_adapter_task_dataset::{
    InputDatasetCompacted,
    InputDatasetCompactedError,
    LogicalPlanDatasetUpdate,
    TaskErrorDatasetUpdate,
    TaskResultDatasetUpdate,
    TransformResultPayload,
};
use kamu_core::{DatasetUpdateKind, PullResultUpToDate};
use kamu_flow_system::*;
use kamu_task_system::{
    LogicalPlan,
    TaskErrorPayload,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpecInput,
};
use odf::dataset::MetadataChainIncrementInterval;
use serde_json::json;

use crate::tests::flow_controllers::{DatasetUpdateFlowControllerHarness, ResolveUpdateKind};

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
        .controller()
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
            TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::Transform).into_task_result(),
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
            }
            .into_task_result(),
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
async fn test_transform_flow_of_a_synced_dataset_pulls_from_its_alias() {
    let harness = FlowControllerTransformHarness::with_update_kind(
        DatasetUpdateFlowControllerHarness::synced_from_url(),
    );
    let dataset_id = harness.add_derivative("alice", "foo");
    let flow = harness
        .make_transform_flow(FlowID::new(1), &dataset_id)
        .await;

    let task = harness.build_task_resource(&flow).await.unwrap();

    DatasetUpdateFlowControllerHarness::assert_sync_from_task(task, &dataset_id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transform_flow_of_some_synced_datasets_stays_in_the_legacy_task_system() {
    for resolve in DatasetUpdateFlowControllerHarness::legacy_pull_sources() {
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
async fn test_transform_flow_records_the_outcomes_of_a_pull_as_those_of_a_legacy_pull() {
    let harness = FlowControllerTransformHarness::with_update_kind(
        DatasetUpdateFlowControllerHarness::synced_from_url(),
    );
    let dataset_id = harness.add_derivative("alice", "foo");
    let flow = harness
        .make_transform_flow(FlowID::new(1), &dataset_id)
        .await;

    for (outcome, expected) in DatasetUpdateFlowControllerHarness::sync_outcomes() {
        pretty_assertions::assert_eq!(harness.map_task_outcome(&flow, outcome).await, expected);
    }
    pretty_assertions::assert_eq!(
        harness.map_synced_no_op(&flow).await,
        DatasetUpdateFlowControllerHarness::synced_up_to_date()
    );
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
            DatasetUpdateFlowControllerHarness::failed(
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
    ];

    let harness = FlowControllerTransformHarness::new();
    let flow = harness
        .make_transform_flow(FlowID::new(1), &dataset_id)
        .await;
    for (outcome, expected) in
        cases
            .into_iter()
            .chain(DatasetUpdateFlowControllerHarness::common_outcomes(
                &dataset_id,
            ))
    {
        pretty_assertions::assert_eq!(harness.map_task_outcome(&flow, outcome).await, expected);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(DatasetUpdateFlowControllerHarness, base)]
struct FlowControllerTransformHarness {
    base: DatasetUpdateFlowControllerHarness,
}

impl FlowControllerTransformHarness {
    fn new() -> Self {
        Self::with_overrides(MockFlowSensorDispatcher::new())
    }

    fn with_overrides(mock_flow_sensor_dispatcher: MockFlowSensorDispatcher) -> Self {
        Self::build(mock_flow_sensor_dispatcher, None)
    }

    fn with_update_kind(resolve: ResolveUpdateKind) -> Self {
        Self::build(MockFlowSensorDispatcher::new(), Some(resolve))
    }

    fn build(
        mock_flow_sensor_dispatcher: MockFlowSensorDispatcher,
        maybe_resolve: Option<ResolveUpdateKind>,
    ) -> Self {
        Self {
            base: DatasetUpdateFlowControllerHarness::new(
                mock_flow_sensor_dispatcher,
                maybe_resolve,
                |b| {
                    b.add::<FlowControllerTransform>();
                },
            ),
        }
    }

    fn add_derivative(&self, owner: &str, name: &str) -> odf::DatasetID {
        self.add_dataset(owner, name, odf::DatasetKind::Derivative)
    }

    async fn make_transform_flow(&self, flow_id: FlowID, dataset_id: &odf::DatasetID) -> FlowState {
        self.make_flow(flow_id, transform_dataset_binding(dataset_id), None)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
