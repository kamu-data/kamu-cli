// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_adapter_flow_dataset::*;
use kamu_adapter_task_dataset::{LogicalPlanDatasetPush, SyncResultPayload, TaskResultDatasetPush};
use kamu_flow_system::*;
use kamu_task_system::{TaskError, TaskOutcome, TaskPayload};
use pretty_assertions::assert_eq;

use crate::tests::flow_controllers::DatasetUpdateFlowControllerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_push_tasks_take_the_destination_and_options_of_the_rule() {
    let harness = FlowControllerPushHarness::new();
    let dataset_id = harness.add_dataset("alice", "foo", odf::DatasetKind::Root);
    let flow = harness.make_push_flow(&dataset_id).await;

    assert_eq!(
        LogicalPlanDatasetPush::from_logical_plan(&harness.build_task_logical_plan(&flow).await)
            .unwrap(),
        LogicalPlanDatasetPush {
            dataset_id: dataset_id.clone(),
            destination: FlowControllerPushHarness::destination(),
            force: true,
            create_if_not_exists: false,
            started_by_administrator: true,
        }
    );

    let task = harness.build_task_request(&flow).await.unwrap();
    assert_eq!(task.account, odf::ResourceOwnerHandle::new_test("alice"));
    let odf::metadata::tasks::TaskSpec::SyncTo(spec) =
        DatasetUpdateFlowControllerHarness::odf_spec(&task.spec)
    else {
        panic!("Not a canonical push: {:?}", task.spec);
    };
    assert_eq!(spec.target.as_ref().unwrap().did, dataset_id);
    assert_eq!(spec.destination, FlowControllerPushHarness::destination());
    assert_eq!(spec.force, Some(true));
    assert_eq!(spec.create_if_not_exists, Some(false));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_push_flow_of_a_deleted_dataset_stays_in_the_legacy_task_system() {
    let harness = FlowControllerPushHarness::new();
    let flow = harness
        .make_push_flow(&odf::DatasetID::new_seeded_ed25519(b"deleted"))
        .await;

    assert!(harness.build_task_request(&flow).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_push_flow_without_its_rule_builds_no_task() {
    for maybe_snapshot in [
        None,
        Some(
            FlowConfigRuleIngest {
                fetch_uncacheable: false,
                fetch_next_iteration: false,
            }
            .into_flow_config(),
        ),
    ] {
        let harness = FlowControllerPushHarness::new();
        let dataset_id = harness.add_dataset("alice", "foo", odf::DatasetKind::Root);
        let flow = harness
            .make_push_flow_with(&dataset_id, maybe_snapshot)
            .await;

        for error in harness.build_errors(&flow).await {
            assert!(error.contains("A push flow has no destination"), "{error}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_push_task_outcomes_are_recorded_as_those_of_legacy_tasks() {
    let sync_result = SyncResultPayload {
        old_block_hash: None,
        new_block_hash: odf::Multihash::from_digest_sha3_256(b"head"),
        num_blocks: 1,
        num_records: 2,
        new_watermark: None,
    };
    let failed = DatasetUpdateFlowControllerHarness::failed;
    let message = "The update failed".to_string();
    let pushed = |sync_result| {
        TaskOutcome::Success(TaskResultDatasetPush { sync_result }.into_task_result())
    };

    let harness = FlowControllerPushHarness::new();
    let flow = harness
        .make_push_flow(&odf::DatasetID::new_seeded_ed25519(b"foo"))
        .await;
    for (outcome, expected) in [
        (
            TaskPayload::to_success(&sync_result).unwrap(),
            pushed(Some(sync_result)),
        ),
        (
            odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {}),
            pushed(None),
        ),
        (
            failed(false, None),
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
struct FlowControllerPushHarness {
    base: DatasetUpdateFlowControllerHarness,
}

impl FlowControllerPushHarness {
    fn new() -> Self {
        Self {
            base: DatasetUpdateFlowControllerHarness::new(
                MockFlowSensorDispatcher::new(),
                None,
                |b| {
                    b.add::<FlowControllerPush>();
                },
            ),
        }
    }

    fn destination() -> odf::metadata::tasks::SyncEndpoint {
        odf::metadata::tasks::SyncEndpoint {
            url: "odf+https://remote.example/foo".to_string(),
            auth: None,
        }
    }

    /// A forced push by an administrator that may not create the remote
    /// dataset, so that every option differs from its default
    async fn make_push_flow(&self, dataset_id: &odf::DatasetID) -> FlowState {
        self.make_push_flow_with(
            dataset_id,
            Some(
                FlowConfigRulePush {
                    destination: Self::destination(),
                    force: true,
                    create_if_not_exists: false,
                    started_by_administrator: true,
                }
                .into_flow_config(),
            ),
        )
        .await
    }

    async fn make_push_flow_with(
        &self,
        dataset_id: &odf::DatasetID,
        maybe_config_snapshot: Option<FlowConfigurationRule>,
    ) -> FlowState {
        self.make_flow(
            FlowID::new(1),
            push_dataset_binding(dataset_id),
            maybe_config_snapshot,
        )
        .await
    }

    /// The errors of building the flow's legacy task and its `Task` resource,
    /// with their reasons
    async fn build_errors(&self, flow: &FlowState) -> [String; 2] {
        [
            self.controller()
                .build_task_logical_plan(flow)
                .await
                .map(|_| ())
                .map_err(|e| format!("{e:?}"))
                .unwrap_err(),
            self.controller()
                .build_task_request(flow)
                .await
                .map(|_| ())
                .map_err(|e| format!("{e:?}"))
                .unwrap_err(),
        ]
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
