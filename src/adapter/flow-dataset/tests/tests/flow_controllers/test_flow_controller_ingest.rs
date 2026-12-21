// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::Utc;
use internal_error::InternalError;
use kamu_adapter_flow_dataset::*;
use kamu_adapter_task_dataset::{
    LogicalPlanDatasetUpdate,
    PollingIngestResultPayload,
    TaskResultDatasetUpdate,
};
use kamu_core::{DatasetUpdateKind, PollingIngestResultUpToDate, PullResultUpToDate};
use kamu_flow_system::*;
use kamu_task_system::{
    LogicalPlan,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpec,
    TaskResourceSpecInput,
};
use odf::dataset::MetadataChainIncrementInterval;
use serde_json::json;

use crate::tests::flow_controllers::{DatasetUpdateFlowControllerHarness, ResolveUpdateKind};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_logical_plan() {
    let harness = FlowControllerIngestHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let ingest_flow = harness.make_default_flow(&foo_dataset_id).await;

    let logical_plan = harness.build_task_logical_plan(&ingest_flow).await;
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
async fn test_ingest_logical_plan_with_config() {
    let harness = FlowControllerIngestHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let ingest_flow = harness
        .make_ingest_flow(
            FlowID::new(1),
            &foo_dataset_id,
            Some(
                FlowConfigRuleIngest {
                    fetch_uncacheable: true,
                    fetch_next_iteration: false,
                }
                .into_flow_config(),
            ),
        )
        .await;

    let logical_plan = harness.build_task_logical_plan(&ingest_flow).await;
    pretty_assertions::assert_eq!(
        logical_plan,
        LogicalPlan {
            plan_type: LogicalPlanDatasetUpdate::TYPE_ID.to_string(),
            payload: json!({
                "dataset_id": foo_dataset_id.to_string(),
                "fetch_uncacheable": true,
            }),
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_propagate_success_up_to_date_causes_no_interaction() {
    let harness = FlowControllerIngestHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let ingest_flow = harness.make_default_flow(&foo_dataset_id).await;

    harness
        .propagate_success(
            &ingest_flow,
            TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::PollingIngest(
                PollingIngestResultUpToDate { uncacheable: false },
            ))
            .into_task_result(),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_propagate_success_updated_notifies_dispatcher() {
    const FLOW_ID: u64 = 1;
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

    let mock_flow_sensor_dispatcher =
        MockFlowSensorDispatcher::with_dispatch_for_resource_update_cause(
            ingest_dataset_binding(&foo_dataset_id),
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
                            "flow_type": FLOW_TYPE_DATASET_INGEST,
                            "maybe_flow_config_snapshot": null,
                        }
                    }
                }),
            },
        );

    let harness = FlowControllerIngestHarness::with_overrides(mock_flow_sensor_dispatcher);

    let ingest_flow = harness
        .make_ingest_flow(FlowID::new(FLOW_ID), &foo_dataset_id, None)
        .await;

    harness
        .propagate_success(
            &ingest_flow,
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
async fn test_ingest_propagate_success_with_more_data_runs_next_iteration() {
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let harness = FlowControllerIngestHarness::expecting_next_iteration(FlowID::new(2));

    let ingest_flow = harness
        .make_ingest_flow(
            FlowID::new(1),
            &foo_dataset_id,
            Some(
                FlowConfigRuleIngest {
                    fetch_uncacheable: false,
                    fetch_next_iteration: true,
                }
                .into_flow_config(),
            ),
        )
        .await;

    harness
        .propagate_success(
            &ingest_flow,
            TaskResultDatasetUpdate::Updated {
                old_head: None,
                new_head: odf::Multihash::from_digest_sha3_256(b"new_head"),
                has_more: true,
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
async fn test_ingest_task_resource_takes_its_options_from_the_configuration() {
    for (maybe_config, expected) in [
        (None, false),
        (
            Some(FlowConfigRuleIngest {
                fetch_uncacheable: true,
                fetch_next_iteration: false,
            }),
            true,
        ),
    ] {
        let harness =
            FlowControllerIngestHarness::with_update_kind(|| Ok(DatasetUpdateKind::PollingIngest));
        let dataset_id = harness.add_root("alice", "foo");
        let flow = harness
            .make_ingest_flow(
                FlowID::new(1),
                &dataset_id,
                maybe_config.map(FlowConfigRuleIngest::into_flow_config),
            )
            .await;

        let task = harness.build_task_resource(&flow).await.unwrap();

        pretty_assertions::assert_eq!(task.account, odf::ResourceOwnerHandle::new_test("alice"));
        let TaskResourceSpecInput::Canonical(TaskResourceSpec::PollingIngest(spec)) = task.spec
        else {
            panic!("Not a canonical polling ingest: {:?}", task.spec);
        };
        let target = spec.params.target.unwrap();
        assert_eq!(target.did, dataset_id);
        assert_eq!(target.account, task.account);
        assert_eq!(spec.params.fetch_uncacheable, Some(expected));
        // The configuration of the node applies
        assert_eq!(spec.params.target_records_per_slice, None);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_flow_of_a_synced_dataset_pulls_from_its_alias() {
    let harness = FlowControllerIngestHarness::with_update_kind(
        DatasetUpdateFlowControllerHarness::synced_from_url(),
    );
    let dataset_id = harness.add_root("alice", "foo");
    let flow = harness.make_default_flow(&dataset_id).await;

    let task = harness.build_task_resource(&flow).await.unwrap();

    DatasetUpdateFlowControllerHarness::assert_sync_from_task(task, &dataset_id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_flow_of_some_synced_datasets_stays_in_the_legacy_task_system() {
    for resolve in DatasetUpdateFlowControllerHarness::legacy_pull_sources() {
        let harness = FlowControllerIngestHarness::with_update_kind(resolve);
        let dataset_id = harness.add_root("alice", "foo");
        let flow = harness.make_default_flow(&dataset_id).await;

        assert!(harness.build_task_resource(&flow).await.is_none());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_flow_records_the_outcomes_of_a_pull_as_those_of_a_legacy_pull() {
    let harness = FlowControllerIngestHarness::with_update_kind(
        DatasetUpdateFlowControllerHarness::synced_from_url(),
    );
    let dataset_id = harness.add_root("alice", "foo");
    let flow = harness.make_default_flow(&dataset_id).await;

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
async fn test_ingest_flow_of_a_deleted_dataset_stays_in_the_legacy_task_system() {
    let harness = FlowControllerIngestHarness::new();
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"deleted");
    let flow = harness.make_default_flow(&dataset_id).await;

    assert!(harness.build_task_resource(&flow).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_task_outcomes_are_recorded_as_those_of_legacy_tasks() {
    let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let old_head = odf::Multihash::from_digest_sha3_256(b"old");
    let new_head = odf::Multihash::from_digest_sha3_256(b"new");
    let watermark = Utc::now();

    let successes = [false, true].map(|has_more| {
        (
            TaskPayload::to_success(&PollingIngestResultPayload {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
                num_blocks: 1,
                num_records: 5,
                new_watermark: Some(watermark),
                has_more,
            })
            .unwrap(),
            TaskOutcome::Success(
                TaskResultDatasetUpdate::Updated {
                    old_head: Some(old_head.clone()),
                    new_head: new_head.clone(),
                    has_more,
                    increment: MetadataChainIncrementInterval {
                        num_blocks: 1,
                        num_records: 5,
                        updated_watermark: Some(watermark),
                    },
                }
                .into_task_result(),
            ),
        )
    });

    let harness = FlowControllerIngestHarness::new();
    let flow = harness.make_default_flow(&dataset_id).await;
    for (outcome, expected) in
        successes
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
async fn test_ingest_task_without_new_data_tells_whether_its_source_is_uncacheable() {
    let cases: [(IsUncacheable, bool); 3] = [
        (|| Ok(false), false),
        (|| Ok(true), true),
        // The flow finishes all the same
        (|| Err(InternalError::new("broken")), false),
    ];
    for (evaluate, uncacheable) in cases {
        let harness = FlowControllerIngestHarness::with_uncacheable(evaluate);
        let flow = harness
            .make_default_flow(&odf::DatasetID::new_seeded_ed25519(b"foo"))
            .await;

        let outcome = harness
            .map_task_outcome(
                &flow,
                odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {}),
            )
            .await;

        pretty_assertions::assert_eq!(
            outcome,
            TaskOutcome::Success(
                TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::PollingIngest(
                    PollingIngestResultUpToDate { uncacheable },
                ))
                .into_task_result()
            )
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type IsUncacheable = fn() -> Result<bool, InternalError>;

/// By default, no mock expects a call
#[derive(Default)]
struct IngestControllerOverrides {
    mock_flow_sensor_dispatcher: MockFlowSensorDispatcher,
    mock_flow_run_service: MockFlowRunService,
    mock_ingest_flow_evaluator: MockIngestFlowEvaluator,
    maybe_resolve: Option<ResolveUpdateKind>,
}

#[oop::extend(DatasetUpdateFlowControllerHarness, base)]
struct FlowControllerIngestHarness {
    base: DatasetUpdateFlowControllerHarness,
}

impl FlowControllerIngestHarness {
    fn new() -> Self {
        Self::with_overrides(MockFlowSensorDispatcher::new())
    }

    fn with_overrides(mock_flow_sensor_dispatcher: MockFlowSensorDispatcher) -> Self {
        Self::build(IngestControllerOverrides {
            mock_flow_sensor_dispatcher,
            ..IngestControllerOverrides::default()
        })
    }

    fn with_update_kind(resolve: ResolveUpdateKind) -> Self {
        Self::build(IngestControllerOverrides {
            maybe_resolve: Some(resolve),
            ..IngestControllerOverrides::default()
        })
    }

    /// Expects one check of whether the source is uncacheable
    fn with_uncacheable(uncacheable: IsUncacheable) -> Self {
        let mut mock_ingest_flow_evaluator = MockIngestFlowEvaluator::new();
        mock_ingest_flow_evaluator
            .expect_is_source_uncacheable()
            .times(1)
            .returning(move |_| uncacheable());
        Self::build(IngestControllerOverrides {
            mock_ingest_flow_evaluator,
            ..IngestControllerOverrides::default()
        })
    }

    /// Expects one dispatch of the flow's success and one automatic run of
    /// the next ingest iteration as `next_flow_id`
    fn expecting_next_iteration(next_flow_id: FlowID) -> Self {
        let mut mock_flow_sensor_dispatcher = MockFlowSensorDispatcher::new();
        mock_flow_sensor_dispatcher
            .expect_dispatch_input_flow_success()
            .times(1)
            .returning(|_, _, _| Ok(()));

        let mut mock_flow_run_service = MockFlowRunService::new();
        mock_flow_run_service
            .expect_run_flow_automatically()
            .withf(|_, flow_binding, activation_causes, _, maybe_config| {
                flow_binding.flow_type == FLOW_TYPE_DATASET_INGEST
                    && matches!(
                        activation_causes.as_slice(),
                        [FlowActivationCause::IterationFinished(_)]
                    )
                    && maybe_config.is_some()
            })
            .times(1)
            .returning(
                move |activation_time, flow_binding, activation_causes, _, maybe_config| {
                    Ok(Flow::new(
                        activation_time,
                        next_flow_id,
                        flow_binding.clone(),
                        activation_causes[0].clone(),
                        maybe_config,
                        None,
                    )
                    .into())
                },
            );

        Self::build(IngestControllerOverrides {
            mock_flow_sensor_dispatcher,
            mock_flow_run_service,
            ..IngestControllerOverrides::default()
        })
    }

    fn build(overrides: IngestControllerOverrides) -> Self {
        Self {
            base: DatasetUpdateFlowControllerHarness::new(
                overrides.mock_flow_sensor_dispatcher,
                overrides.maybe_resolve,
                |b| {
                    b.add::<FlowControllerIngest>()
                        .add_value(overrides.mock_flow_run_service)
                        .bind::<dyn FlowRunService, MockFlowRunService>()
                        .add_value(overrides.mock_ingest_flow_evaluator)
                        .bind::<dyn IngestFlowEvaluator, MockIngestFlowEvaluator>();
                },
            ),
        }
    }

    fn add_root(&self, owner: &str, name: &str) -> odf::DatasetID {
        self.add_dataset(owner, name, odf::DatasetKind::Root)
    }

    /// Without a configuration
    async fn make_default_flow(&self, dataset_id: &odf::DatasetID) -> FlowState {
        self.make_ingest_flow(FlowID::new(1), dataset_id, None)
            .await
    }

    async fn make_ingest_flow(
        &self,
        flow_id: FlowID,
        dataset_id: &odf::DatasetID,
        maybe_config_snapshot: Option<FlowConfigurationRule>,
    ) -> FlowState {
        self.make_flow(
            flow_id,
            ingest_dataset_binding(dataset_id),
            maybe_config_snapshot,
        )
        .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
