// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_adapter_flow_dataset::*;
use kamu_adapter_task_dataset::{
    DatasetInconsistency,
    ExecutionDenied,
    LogicalPlanDatasetVerify,
    TaskErrorDatasetVerify,
    TaskResultDatasetVerify,
    VerificationFailed,
    VerificationProblem,
    VerifyResultPayload,
};
use kamu_flow_system::*;
use kamu_task_system::{
    LogicalPlan,
    TaskError,
    TaskErrorPayload,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpec,
    TaskResourceSpecInput,
};
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::tests::flow_controllers::DatasetUpdateFlowControllerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_verify_tasks_replay_the_transform_only_when_the_rule_asks() {
    let harness = FlowControllerVerifyHarness::new();
    let dataset_id = harness.add_dataset("alice", "foo", odf::DatasetKind::Derivative);

    for (flow_id, maybe_replay_transform, replay_transform) in [
        (1, None, false),
        (2, Some(false), false),
        (3, Some(true), true),
    ] {
        let flow = harness
            .make_verify_flow(FlowID::new(flow_id), &dataset_id, maybe_replay_transform)
            .await;

        assert_eq!(
            harness.build_task_logical_plan(&flow).await,
            LogicalPlan {
                plan_type: LogicalPlanDatasetVerify::TYPE_ID.to_string(),
                payload: json!({
                    "dataset_id": dataset_id.to_string(),
                    "replay_transform": replay_transform,
                }),
            }
        );

        let task = harness.build_task_resource(&flow).await.unwrap();
        assert_eq!(task.account, odf::ResourceOwnerHandle::new_test("alice"));
        let TaskResourceSpecInput::Canonical(TaskResourceSpec::Odf(
            odf::metadata::tasks::TaskSpec::Verify(spec),
        )) = task.spec
        else {
            panic!("Not a canonical verification: {:?}", task.spec);
        };
        assert_eq!(spec.target.unwrap().did, dataset_id);
        assert_eq!(spec.replay_transform, Some(replay_transform));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_verify_flow_of_a_deleted_dataset_stays_in_the_legacy_task_system() {
    let harness = FlowControllerVerifyHarness::new();
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"deleted");
    let flow = harness
        .make_verify_flow(FlowID::new(1), &dataset_id, None)
        .await;

    assert!(harness.build_task_resource(&flow).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_verify_task_outcomes_are_recorded_as_those_of_legacy_tasks() {
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let verify_result = VerifyResultPayload {
        verified_head: odf::Multihash::from_digest_sha3_256(b"head"),
        replayed_transform: true,
    };
    let verification_failed = VerificationFailed {
        problem: VerificationProblem::BlockMalformed,
        block_hash: odf::Multihash::from_digest_sha3_256(b"block"),
    };
    let denied = ExecutionDenied::new(dataset_id.clone());
    let failed = DatasetUpdateFlowControllerHarness::failed;
    let message = "The update failed".to_string();

    let harness = FlowControllerVerifyHarness::new();
    let flow = harness
        .make_verify_flow(FlowID::new(1), &dataset_id, None)
        .await;
    for (outcome, expected) in [
        (
            TaskPayload::to_success(&verify_result).unwrap(),
            TaskOutcome::Success(TaskResultDatasetVerify { verify_result }.into_task_result()),
        ),
        (
            failed(false, Some(verification_failed.to_task_error().unwrap())),
            TaskOutcome::Failed(
                TaskErrorDatasetVerify::Inconsistent(DatasetInconsistency {
                    message: message.clone(),
                    details: verification_failed,
                })
                .into_task_error(),
            ),
        ),
        (
            failed(false, Some(denied.to_task_error().unwrap())),
            TaskOutcome::Failed(TaskError::general(message.clone(), false)),
        ),
        (
            failed(true, None),
            TaskOutcome::Failed(TaskError::general(message, true)),
        ),
        (
            odf::metadata::tasks::TaskOutcome::Cancelled(
                odf::metadata::tasks::TaskOutcomeCancelled {},
            ),
            TaskOutcome::Cancelled,
        ),
    ] {
        assert_eq!(harness.map_task_outcome(&flow, outcome).await, expected);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(DatasetUpdateFlowControllerHarness, base)]
struct FlowControllerVerifyHarness {
    base: DatasetUpdateFlowControllerHarness,
}

impl FlowControllerVerifyHarness {
    fn new() -> Self {
        Self {
            base: DatasetUpdateFlowControllerHarness::new(
                MockFlowSensorDispatcher::new(),
                None,
                |b| {
                    b.add::<FlowControllerVerify>();
                },
            ),
        }
    }

    async fn make_verify_flow(
        &self,
        flow_id: FlowID,
        dataset_id: &odf::DatasetID,
        maybe_replay_transform: Option<bool>,
    ) -> FlowState {
        self.make_flow(
            flow_id,
            verify_dataset_binding(dataset_id),
            maybe_replay_transform.map(|replay_transform| {
                FlowConfigRuleVerify { replay_transform }.into_flow_config()
            }),
        )
        .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
