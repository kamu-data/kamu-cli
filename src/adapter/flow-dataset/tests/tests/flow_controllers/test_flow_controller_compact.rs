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
    CompactionResultPayload,
    LogicalPlanDatasetHardCompact,
    TaskResultDatasetHardCompact,
};
use kamu_core::CompactionResult;
use kamu_flow_system::*;
use kamu_task_system::{
    LogicalPlan,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpec,
    TaskResourceSpecInput,
};
use serde_json::json;

use crate::tests::flow_controllers::DatasetUpdateFlowControllerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_logical_plan() {
    let harness = FlowControllerCompactHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let compaction_flow = harness
        .make_compaction_flow(FlowID::new(1), &foo_dataset_id, None)
        .await;

    let logical_plan = harness.build_task_logical_plan(&compaction_flow).await;
    pretty_assertions::assert_eq!(
        logical_plan,
        LogicalPlan {
            plan_type: LogicalPlanDatasetHardCompact::TYPE_ID.to_string(),
            payload: json!({
                "dataset_id": foo_dataset_id.to_string(),
                "max_slice_records": serde_json::Value::Null,
                "max_slice_size": serde_json::Value::Null,
            }),
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_logical_plan_with_config() {
    let harness = FlowControllerCompactHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let compaction_flow = harness
        .make_compaction_flow(
            FlowID::new(1),
            &foo_dataset_id,
            Some(
                FlowConfigRuleCompact::try_new(1024, 100)
                    .unwrap()
                    .into_flow_config(),
            ),
        )
        .await;

    let logical_plan = harness.build_task_logical_plan(&compaction_flow).await;
    pretty_assertions::assert_eq!(
        logical_plan,
        LogicalPlan {
            plan_type: LogicalPlanDatasetHardCompact::TYPE_ID.to_string(),
            payload: json!({
                "dataset_id": foo_dataset_id.to_string(),
                "max_slice_records": 100,
                "max_slice_size": 1024,
            }),
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_propagate_success_untouched_causes_no_interaction() {
    let harness = FlowControllerCompactHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let compaction_flow = harness
        .make_compaction_flow(FlowID::new(1), &foo_dataset_id, None)
        .await;

    harness
        .propagate_success(&compaction_flow, CompactionResult::NothingToDo)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_propagate_success_compacted_notifies_dispatcher() {
    const FLOW_ID: u64 = 1;
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old_head");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

    let mock_flow_sensor_dispatcher =
        MockFlowSensorDispatcher::with_dispatch_for_resource_update_cause(
            compaction_dataset_binding(&foo_dataset_id),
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
                            "flow_type": FLOW_TYPE_DATASET_COMPACT,
                            "maybe_flow_config_snapshot": null,
                        }
                    }
                }),
            },
        );

    let harness = FlowControllerCompactHarness::with_overrides(mock_flow_sensor_dispatcher);

    let compaction_flow = harness
        .make_compaction_flow(FlowID::new(FLOW_ID), &foo_dataset_id, None)
        .await;

    harness
        .propagate_success(
            &compaction_flow,
            CompactionResult::Success {
                old_head,
                new_head,
                old_num_blocks: 100,
                new_num_blocks: 15,
            },
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_task_resource_has_the_limits_of_the_flow() {
    let harness = FlowControllerCompactHarness::new();
    let dataset_id = harness.add_dataset("alice", "foo", odf::DatasetKind::Root);

    for (flow_id, rule, max_slice_size, max_slice_records) in [
        (1, None, None, None),
        (
            2,
            Some(FlowConfigRuleCompact::try_new(300_000_001, 100).unwrap()),
            Some(300_000_001),
            Some(100),
        ),
    ] {
        let flow = harness
            .make_compaction_flow(
                FlowID::new(flow_id),
                &dataset_id,
                rule.map(FlowConfigRuleCompact::into_flow_config),
            )
            .await;

        let task = harness.build_task_resource(&flow).await.unwrap();

        pretty_assertions::assert_eq!(task.account, odf::ResourceOwnerHandle::new_test("alice"));
        let TaskResourceSpecInput::Canonical(TaskResourceSpec::Odf(
            odf::metadata::tasks::TaskSpec::Compaction(spec),
        )) = task.spec
        else {
            panic!("Not a canonical compaction: {:?}", task.spec);
        };
        assert_eq!(spec.target.unwrap().did, dataset_id);
        assert_eq!(spec.max_slice_size.map(u64::from), max_slice_size);
        assert_eq!(spec.max_slice_records, max_slice_records);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_flow_of_a_deleted_dataset_stays_in_the_legacy_task_system() {
    let harness = FlowControllerCompactHarness::new();
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"deleted");
    let flow = harness
        .make_compaction_flow(FlowID::new(1), &dataset_id, None)
        .await;

    assert!(harness.build_task_resource(&flow).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_compact_task_outcomes_are_recorded_as_those_of_legacy_tasks() {
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let (chain, result) = DatasetUpdateFlowControllerHarness::rewritten_chain();
    let succeeded = |result: CompactionResult| {
        TaskOutcome::Success(
            TaskResultDatasetHardCompact {
                compaction_result: result,
            }
            .into_task_result(),
        )
    };

    let cases = [
        (
            TaskPayload::to_success(&CompactionResultPayload { chain }).unwrap(),
            succeeded(result),
        ),
        (
            odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {}),
            succeeded(CompactionResult::NothingToDo),
        ),
    ];

    let harness = FlowControllerCompactHarness::new();
    let flow = harness
        .make_compaction_flow(FlowID::new(1), &dataset_id, None)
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
struct FlowControllerCompactHarness {
    base: DatasetUpdateFlowControllerHarness,
}

impl FlowControllerCompactHarness {
    fn new() -> Self {
        Self::with_overrides(MockFlowSensorDispatcher::new())
    }

    fn with_overrides(mock_flow_sensor_dispatcher: MockFlowSensorDispatcher) -> Self {
        Self {
            base: DatasetUpdateFlowControllerHarness::new(mock_flow_sensor_dispatcher, None, |b| {
                b.add::<FlowControllerCompact>();
            }),
        }
    }

    async fn make_compaction_flow(
        &self,
        flow_id: FlowID,
        dataset_id: &odf::DatasetID,
        maybe_config_snapshot: Option<FlowConfigurationRule>,
    ) -> FlowState {
        self.make_flow(
            flow_id,
            compaction_dataset_binding(dataset_id),
            maybe_config_snapshot,
        )
        .await
    }

    async fn propagate_success(&self, flow_state: &FlowState, compaction_result: CompactionResult) {
        let task_result = TaskResultDatasetHardCompact { compaction_result }.into_task_result();
        self.base.propagate_success(flow_state, task_result).await;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
