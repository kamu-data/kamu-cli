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
    DatasetResetOldHeadMismatch,
    HeadMoved,
    LogicalPlanDatasetReset,
    ResetHeadNotFound,
    ResetResultPayload,
    TaskErrorDatasetReset,
    TaskResultDatasetReset,
};
use kamu_core::ResetResult;
use kamu_flow_system::*;
use kamu_task_system::{
    LogicalPlan,
    TaskErrorPayload,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpec,
    TaskResourceSpecInput,
};
use serde_json::json;

use crate::tests::flow_controllers::DatasetUpdateFlowControllerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_logical_plan_with_config() {
    let harness = FlowControllerResetHarness::new();

    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old_head");

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let reset_flow = harness
        .make_reset_flow(
            FlowID::new(1),
            &foo_dataset_id,
            Some(
                FlowConfigRuleReset {
                    new_head_hash: Some(new_head.clone()),
                    old_head_hash: Some(old_head.clone()),
                }
                .into_flow_config(),
            ),
        )
        .await;

    let logical_plan = harness.build_task_logical_plan(&reset_flow).await;
    pretty_assertions::assert_eq!(
        logical_plan,
        LogicalPlan {
            plan_type: LogicalPlanDatasetReset::TYPE_ID.to_string(),
            payload: json!({
                "dataset_id": foo_dataset_id.to_string(),
                "new_head_hash": new_head.to_string(),
                "old_head_hash": old_head.to_string(),
            }),
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_propagate_success_untouched_causes_no_interaction() {
    let harness = FlowControllerResetHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let head = odf::Multihash::from_digest_sha3_256(b"head");

    let reset_flow = harness
        .make_reset_flow(
            FlowID::new(1),
            &foo_dataset_id,
            Some(
                FlowConfigRuleReset {
                    new_head_hash: Some(head.clone()),
                    old_head_hash: Some(head.clone()),
                }
                .into_flow_config(),
            ),
        )
        .await;

    harness
        .propagate_success(
            &reset_flow,
            ResetResult {
                old_head: Some(head.clone()),
                new_head: head,
            },
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_propagate_success_compacted_notifies_dispatcher() {
    const FLOW_ID: u64 = 1;
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old_head");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

    let mock_flow_sensor_dispatcher =
        MockFlowSensorDispatcher::with_dispatch_for_resource_update_cause(
            reset_dataset_binding(&foo_dataset_id),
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
                            "flow_type": FLOW_TYPE_DATASET_RESET,
                            "maybe_flow_config_snapshot": Some(json!({
                                "ResetRule": {
                                    "new_head_hash": new_head.to_string(),
                                    "old_head_hash": old_head.to_string()
                                }
                            })),
                        }
                    }
                }),
            },
        );

    let harness = FlowControllerResetHarness::with_overrides(mock_flow_sensor_dispatcher);

    let reset_flow = harness
        .make_reset_flow(
            FlowID::new(FLOW_ID),
            &foo_dataset_id,
            Some(
                FlowConfigRuleReset {
                    new_head_hash: Some(new_head.clone()),
                    old_head_hash: Some(old_head.clone()),
                }
                .into_flow_config(),
            ),
        )
        .await;

    harness
        .propagate_success(
            &reset_flow,
            ResetResult {
                old_head: Some(old_head),
                new_head,
            },
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_task_resource_has_the_heads_of_the_rule() {
    let harness = FlowControllerResetHarness::new();
    let dataset_id = harness.add_dataset("alice", "foo", odf::DatasetKind::Root);
    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old_head");
    let flow = harness
        .make_reset_flow(
            FlowID::new(1),
            &dataset_id,
            Some(
                FlowConfigRuleReset {
                    new_head_hash: Some(new_head.clone()),
                    old_head_hash: Some(old_head.clone()),
                }
                .into_flow_config(),
            ),
        )
        .await;

    let task = harness.build_task_resource(&flow).await.unwrap();

    pretty_assertions::assert_eq!(task.account, odf::ResourceOwnerHandle::new_test("alice"));
    let TaskResourceSpecInput::Canonical(TaskResourceSpec::Odf(
        odf::metadata::tasks::TaskSpec::Reset(spec),
    )) = task.spec
    else {
        panic!("Not a canonical reset: {:?}", task.spec);
    };
    assert_eq!(spec.target.unwrap().did, dataset_id);
    assert_eq!(spec.new_block_hash, Some(new_head));
    assert_eq!(spec.old_block_hash, Some(old_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_flow_of_a_deleted_dataset_stays_in_the_legacy_task_system() {
    let harness = FlowControllerResetHarness::new();
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"deleted");
    let flow = harness
        .make_reset_flow(FlowID::new(1), &dataset_id, None)
        .await;

    assert!(harness.build_task_resource(&flow).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_task_outcomes_are_recorded_as_those_of_legacy_tasks() {
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new");
    let head_moved = HeadMoved {
        expected_head: Some(old_head.clone()),
        actual_head: Some(new_head.clone()),
    };
    let head_not_found = ResetHeadNotFound {
        new_block_hash: new_head.clone(),
    };

    let cases = [
        (
            TaskPayload::to_success(&ResetResultPayload {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
            })
            .unwrap(),
            FlowControllerResetHarness::succeeded(&old_head, &new_head),
        ),
        (
            DatasetUpdateFlowControllerHarness::failed(
                false,
                Some(head_moved.to_task_error().unwrap()),
            ),
            TaskOutcome::Failed(
                TaskErrorDatasetReset::OldHeadMismatch(DatasetResetOldHeadMismatch {
                    expected_head: old_head.clone(),
                    actual_head: new_head.clone(),
                })
                .into_task_error(),
            ),
        ),
        (
            DatasetUpdateFlowControllerHarness::failed(
                false,
                Some(head_not_found.to_task_error().unwrap()),
            ),
            TaskOutcome::Failed(TaskErrorDatasetReset::ResetHeadNotFound.into_task_error()),
        ),
    ];

    let harness = FlowControllerResetHarness::new();
    let flow = harness
        .make_reset_flow(FlowID::new(1), &dataset_id, None)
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

#[test_log::test(tokio::test)]
async fn test_reset_task_that_moved_nothing_has_the_head_of_the_rule() {
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let head = odf::Multihash::from_digest_sha3_256(b"head");
    let harness = FlowControllerResetHarness::new();

    // To a given block, and to the `Seed`
    for (flow_id, new_head_hash) in [(1, Some(head.clone())), (2, None)] {
        let flow = harness
            .make_reset_flow(
                FlowID::new(flow_id),
                &dataset_id,
                Some(
                    FlowConfigRuleReset {
                        new_head_hash,
                        old_head_hash: Some(head.clone()),
                    }
                    .into_flow_config(),
                ),
            )
            .await;

        let outcome = harness
            .map_task_outcome(
                &flow,
                odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {}),
            )
            .await;

        pretty_assertions::assert_eq!(outcome, FlowControllerResetHarness::succeeded(&head, &head));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(DatasetUpdateFlowControllerHarness, base)]
struct FlowControllerResetHarness {
    base: DatasetUpdateFlowControllerHarness,
}

impl FlowControllerResetHarness {
    fn new() -> Self {
        Self::with_overrides(MockFlowSensorDispatcher::new())
    }

    fn with_overrides(mock_flow_sensor_dispatcher: MockFlowSensorDispatcher) -> Self {
        Self {
            base: DatasetUpdateFlowControllerHarness::new(mock_flow_sensor_dispatcher, None, |b| {
                b.add::<FlowControllerReset>();
            }),
        }
    }

    async fn make_reset_flow(
        &self,
        flow_id: FlowID,
        dataset_id: &odf::DatasetID,
        maybe_config_snapshot: Option<FlowConfigurationRule>,
    ) -> FlowState {
        self.make_flow(
            flow_id,
            reset_dataset_binding(dataset_id),
            maybe_config_snapshot,
        )
        .await
    }

    async fn propagate_success(&self, flow_state: &FlowState, reset_result: ResetResult) {
        let task_result = TaskResultDatasetReset { reset_result }.into_task_result();
        self.base.propagate_success(flow_state, task_result).await;
    }

    fn succeeded(old_head: &odf::Multihash, new_head: &odf::Multihash) -> TaskOutcome {
        TaskOutcome::Success(
            TaskResultDatasetReset {
                reset_result: ResetResult {
                    old_head: Some(old_head.clone()),
                    new_head: new_head.clone(),
                },
            }
            .into_task_result(),
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
