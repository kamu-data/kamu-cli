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
use kamu_adapter_flow_dataset::*;
use kamu_adapter_task_dataset::{
    LogicalPlanDatasetResetToMetadata,
    ResetToMetadataResultPayload,
    TaskResultDatasetResetToMetadata,
};
use kamu_core::CompactionResult;
use kamu_flow_system::*;
use kamu_task_system::{LogicalPlan, TaskOutcome, TaskPayload, TaskResourceSpecInput};
use serde_json::json;

use crate::tests::flow_controllers::DatasetUpdateFlowControllerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_to_metadata_logical_plan() {
    let harness = FlowControllerResetToMetadataHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let reset_to_metadata_flow = harness
        .make_reset_to_metadata_flow(FlowID::new(1), &foo_dataset_id)
        .await;

    let logical_plan = harness
        .build_task_logical_plan(&reset_to_metadata_flow)
        .await;
    pretty_assertions::assert_eq!(
        logical_plan,
        LogicalPlan {
            plan_type: LogicalPlanDatasetResetToMetadata::TYPE_ID.to_string(),
            payload: json!({
                "dataset_id": foo_dataset_id.to_string(),
            }),
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_to_metadata_propagate_success_untouched_causes_no_interaction() {
    let harness = FlowControllerResetToMetadataHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let reset_to_metadata_flow = harness
        .make_reset_to_metadata_flow(FlowID::new(1), &foo_dataset_id)
        .await;

    harness
        .propagate_success(&reset_to_metadata_flow, CompactionResult::NothingToDo)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_propagate_success_compacted_notifies_dispatcher() {
    const FLOW_ID: u64 = 1;
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old_head");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

    let mut mock_flow_sensor_dispatcher =
        MockFlowSensorDispatcher::with_dispatch_for_resource_update_cause(
            reset_to_metadata_dataset_binding(&foo_dataset_id),
            FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                changes: ResourceChanges::Breaking,
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                details: json!({
                    "dataset_id": foo_dataset_id.to_string(),
                    "new_head": new_head.to_string(),
                    "old_head_maybe": old_head.to_string(),
                    "source": {
                        "UpstreamFlow": {
                            "flow_id": FLOW_ID,
                            "flow_type": FLOW_TYPE_DATASET_RESET_TO_METADATA,
                            "maybe_flow_config_snapshot": null,
                        }
                    }
                }),
            },
        );
    FlowControllerResetToMetadataHarness::expect_own_sensor(
        &mut mock_flow_sensor_dispatcher,
        &foo_dataset_id,
        None,
    );

    let harness = FlowControllerResetToMetadataHarness::with_overrides(mock_flow_sensor_dispatcher);

    let reset_to_metadata_flow = harness
        .make_reset_to_metadata_flow(FlowID::new(FLOW_ID), &foo_dataset_id)
        .await;

    harness
        .propagate_success(
            &reset_to_metadata_flow,
            CompactionResult::Success {
                old_head,
                new_head,
                old_num_blocks: 50,
                new_num_blocks: 4,
            },
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_to_metadata_propagate_success_reactivates_own_sensor() {
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let mut mock_own_sensor = MockFlowSensor::new();
    mock_own_sensor
        .expect_on_activated()
        .times(1)
        .returning(|_, _| Ok(()));

    let mut mock_flow_sensor_dispatcher = MockFlowSensorDispatcher::new();
    mock_flow_sensor_dispatcher
        .expect_dispatch_input_flow_success()
        .returning(|_, _, _| Ok(()));
    FlowControllerResetToMetadataHarness::expect_own_sensor(
        &mut mock_flow_sensor_dispatcher,
        &foo_dataset_id,
        Some(mock_own_sensor),
    );

    let harness = FlowControllerResetToMetadataHarness::with_overrides(mock_flow_sensor_dispatcher);

    let reset_to_metadata_flow = harness
        .make_reset_to_metadata_flow(FlowID::new(1), &foo_dataset_id)
        .await;

    harness
        .propagate_success(
            &reset_to_metadata_flow,
            CompactionResult::Success {
                old_head: odf::Multihash::from_digest_sha3_256(b"old_head"),
                new_head: odf::Multihash::from_digest_sha3_256(b"new_head"),
                old_num_blocks: 50,
                new_num_blocks: 4,
            },
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_to_metadata_task_resource_belongs_to_the_owner_of_the_dataset() {
    let harness = FlowControllerResetToMetadataHarness::new();
    let dataset_id = harness.add_dataset("alice", "foo", odf::DatasetKind::Derivative);
    let flow = harness
        .make_reset_to_metadata_flow(FlowID::new(1), &dataset_id)
        .await;

    let task = harness.build_task_request(&flow).await.unwrap();

    pretty_assertions::assert_eq!(
        task.account,
        odf::ResourceOwnerHandle::new_user_seeded("alice")
    );
    let TaskResourceSpecInput::Canonical(spec) = task.spec else {
        panic!("The spec is not canonical: {:?}", task.spec);
    };
    assert_eq!(
        spec.kind(),
        "https://kamu.dev/schemas/tasks/v1alpha1/ResetToMetadata"
    );
    assert_eq!(spec.target().unwrap().did, dataset_id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_to_metadata_flow_of_a_deleted_dataset_stays_in_the_legacy_task_system() {
    let harness = FlowControllerResetToMetadataHarness::new();
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"deleted");
    let flow = harness
        .make_reset_to_metadata_flow(FlowID::new(1), &dataset_id)
        .await;

    assert!(harness.build_task_request(&flow).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_to_metadata_task_outcomes_are_recorded_as_those_of_legacy_tasks() {
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let (chain, result) = DatasetUpdateFlowControllerHarness::rewritten_chain();
    let succeeded = |result: CompactionResult| {
        TaskOutcome::Success(
            TaskResultDatasetResetToMetadata {
                compaction_metadata_only_result: result,
            }
            .into_task_result(),
        )
    };

    let cases = [
        (
            TaskPayload::to_success(&ResetToMetadataResultPayload { chain }).unwrap(),
            succeeded(result),
        ),
        (
            odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {}),
            succeeded(CompactionResult::NothingToDo),
        ),
    ];

    let harness = FlowControllerResetToMetadataHarness::new();
    let flow = harness
        .make_reset_to_metadata_flow(FlowID::new(1), &dataset_id)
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
struct FlowControllerResetToMetadataHarness {
    base: DatasetUpdateFlowControllerHarness,
}

impl FlowControllerResetToMetadataHarness {
    fn new() -> Self {
        Self::with_overrides(MockFlowSensorDispatcher::new())
    }

    fn with_overrides(mock_flow_sensor_dispatcher: MockFlowSensorDispatcher) -> Self {
        Self {
            base: DatasetUpdateFlowControllerHarness::new(mock_flow_sensor_dispatcher, None, |b| {
                b.add::<FlowControllerResetToMetadata>();
            }),
        }
    }

    fn expect_own_sensor(
        mock_flow_sensor_dispatcher: &mut MockFlowSensorDispatcher,
        dataset_id: &odf::DatasetID,
        own_sensor: Option<MockFlowSensor>,
    ) {
        let own_scope = FlowScopeDataset::make_scope(dataset_id);
        let own_sensor = own_sensor.map(|sensor| Arc::new(sensor) as Arc<dyn FlowSensor>);
        mock_flow_sensor_dispatcher
            .expect_find_sensor()
            .withf(move |scope| *scope == own_scope)
            .times(1)
            .return_once(move |_| own_sensor);
    }

    async fn make_reset_to_metadata_flow(
        &self,
        flow_id: FlowID,
        dataset_id: &odf::DatasetID,
    ) -> FlowState {
        self.make_flow(flow_id, reset_to_metadata_dataset_binding(dataset_id), None)
            .await
    }

    async fn propagate_success(&self, flow_state: &FlowState, compaction_result: CompactionResult) {
        let task_result = TaskResultDatasetResetToMetadata {
            compaction_metadata_only_result: compaction_result,
        }
        .into_task_result();
        self.base.propagate_success(flow_state, task_result).await;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
