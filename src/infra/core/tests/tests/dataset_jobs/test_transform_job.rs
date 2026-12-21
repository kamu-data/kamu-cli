// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, TimeZone, Utc};
use job_hooks::JobHookError;
use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu::*;
use kamu_core::testing::ReportedHeads;
use kamu_core::*;
use kamu_datasets::{CreateDatasetResult, MockDatasetPermissionChecker, ResolvedDataset};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use time_source::SystemTimeSourceStub;

use super::recording_hooks::RecordingHooks;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_calls_hooks_and_commits() {
    let harness = TransformJobHarness::new().await;
    let plan = harness.elaborate().await;
    let (old_head, new_head) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::default();
    let result = harness.run(None, &hooks).await;

    assert_matches!(result, Ok(TransformResult::Updated { .. }));
    assert_eq!(hooks.planned(), vec![plan.clone()]);
    assert_eq!(harness.executed(), vec![plan]);
    assert_eq!(hooks.committed(), vec![(old_head, new_head.clone())]);
    assert_eq!(harness.get_head(&harness.bar).await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_redoes_interrupted_commit_without_another_engine_run() {
    let harness = TransformJobHarness::new().await;
    let (_, new_head) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::interrupting_commits(2);
    let result = harness.run(None, &hooks).await;

    assert_matches!(result, Ok(TransformResult::Updated { .. }));
    assert_eq!(harness.executed().len(), 1);
    assert_eq!(hooks.committed().len(), 3);
    assert_eq!(harness.get_head(&harness.bar).await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_fails_when_every_commit_is_interrupted() {
    let harness = TransformJobHarness::new().await;
    let (old_head, _) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::interrupting_commits(usize::MAX);
    let result = harness.run(None, &hooks).await;

    // Not an interruption, after which the caller would run the job again
    assert_matches!(result, Err(TransformJobError::Internal(_)));
    assert_eq!(harness.executed().len(), 1);
    assert_eq!(harness.get_head(&harness.bar).await, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_follows_stored_plan() {
    let harness = TransformJobHarness::new().await;
    let stored_plan = harness.elaborate().await;

    // The input and the clock advance after the plan was stored
    harness.move_head_concurrently(&harness.foo).await;
    harness.advance_clock();
    assert_ne!(harness.elaborate().await, stored_plan);

    harness
        .assert_transforms_by(stored_plan.clone(), stored_plan)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_plans_afresh_after_head_moved() {
    let harness = TransformJobHarness::new().await;
    let stored_plan = harness.elaborate().await;

    harness.move_head_concurrently(&harness.bar).await;
    let fresh_plan = harness.elaborate().await;
    assert_ne!(fresh_plan, stored_plan);

    harness.assert_transforms_by(stored_plan, fresh_plan).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_plans_afresh_on_mismatch() {
    let harness = TransformJobHarness::new().await;
    let fresh_plan = harness.elaborate().await;
    let mut stored_plan = fresh_plan.clone();
    stored_plan.query_inputs[0].prev_offset = Some(0);

    harness.assert_transforms_by(stored_plan, fresh_plan).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_up_to_date_after_concurrent_transform() {
    let harness = TransformJobHarness::new().await;
    let stored_plan = harness.elaborate().await;
    harness.transform_concurrently().await;

    let hooks = RecordingHooks::default();
    let result = harness.run(Some(stored_plan), &hooks).await;

    assert_matches!(result, Ok(TransformResult::UpToDate));
    harness.assert_nothing_done(&hooks);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_deleted_dataset() {
    let harness = TransformJobHarness::new().await;
    let stored_plan = harness.elaborate().await;
    harness.delete_dataset(&harness.bar).await;

    for maybe_stored_plan in [None, Some(stored_plan)] {
        let hooks = RecordingHooks::default();
        assert_matches!(
            harness.run(maybe_stored_plan, &hooks).await,
            Err(TransformJobError::NotFound(_))
        );
        harness.assert_nothing_done(&hooks);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_access_refused() {
    let (_, foo_id) = odf::DatasetID::new_generated_ed25519();
    let (_, bar_id) = odf::DatasetID::new_generated_ed25519();

    for (denied, denied_id) in [("input", &foo_id), ("target", &bar_id)] {
        let harness =
            TransformJobHarness::new_denying(&foo_id, &bar_id, HashSet::from([denied_id.clone()]))
                .await;
        let stored_plan = harness.elaborate().await;

        for maybe_stored_plan in [None, Some(stored_plan)] {
            let hooks = RecordingHooks::default();
            assert_matches!(
                harness.run(maybe_stored_plan, &hooks).await,
                Err(TransformJobError::NotFound(e)) if e.dataset_ref.id() == Some(denied_id),
                "{denied}"
            );
            harness.assert_nothing_done(&hooks);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_access_refused_when_up_to_date() {
    let (_, foo_id) = odf::DatasetID::new_generated_ed25519();
    let (_, bar_id) = odf::DatasetID::new_generated_ed25519();
    let harness =
        TransformJobHarness::new_denying(&foo_id, &bar_id, HashSet::from([foo_id.clone()])).await;
    harness.transform_concurrently().await;

    assert_matches!(
        harness.run(None, &RecordingHooks::default()).await,
        Err(TransformJobError::NotFound(e)) if e.dataset_ref.id() == Some(&foo_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_deleted_input() {
    let harness = TransformJobHarness::new().await;
    let stored_plan = harness.elaborate().await;
    harness.delete_dataset(&harness.foo).await;

    for maybe_stored_plan in [None, Some(stored_plan)] {
        let hooks = RecordingHooks::default();
        assert_matches!(
            harness.run(maybe_stored_plan, &hooks).await,
            Err(TransformJobError::Elaborate(TransformElaborateError::InputNotFound(e)))
                if e.dataset_ref.id() == Some(&harness.foo.dataset_handle.id)
        );
        harness.assert_nothing_done(&hooks);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_stopped_when_planned() {
    let harness = TransformJobHarness::new().await;
    let (old_head, _) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::stopping_when_planned();
    let result = harness.run(None, &hooks).await;

    assert_matches!(result, Err(TransformJobError::Hook(JobHookError::Stopped)));
    assert_eq!(harness.executed(), vec![]);
    assert_eq!(harness.get_head(&harness.bar).await, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_stopped_on_commit() {
    let harness = TransformJobHarness::new().await;
    let (old_head, _) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::stopping_on_commit();
    let result = harness.run(None, &hooks).await;

    assert_matches!(result, Err(TransformJobError::Hook(JobHookError::Stopped)));
    assert_eq!(harness.executed().len(), 1);
    assert_eq!(harness.get_head(&harness.bar).await, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Root `foo` with a watermark, and its derivative `bar`, never transformed.
/// The executor is a mock that reports the heads of [`Self::prepare_new_head`]
#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct TransformJobHarness {
    base_use_case_harness: BaseUseCaseHarness,
    system_time_source_stub: SystemTimeSourceStub,
    transform_planner: Arc<dyn TransformPlanner>,
    job: Arc<dyn TransformJob>,
    reported_heads: ReportedHeads,
    executed: Arc<Mutex<Vec<TransformPlanPayload>>>,
    foo: CreateDatasetResult,
    bar: CreateDatasetResult,
}

impl TransformJobHarness {
    const OPERATION_ID: &str = "attempt-1";

    async fn new() -> Self {
        let (_, foo_id) = odf::DatasetID::new_generated_ed25519();
        let (_, bar_id) = odf::DatasetID::new_generated_ed25519();
        Self::new_denying(&foo_id, &bar_id, HashSet::new()).await
    }

    async fn new_denying(
        foo_id: &odf::DatasetID,
        bar_id: &odf::DatasetID,
        denied_ids: HashSet<odf::DatasetID>,
    ) -> Self {
        let system_time_source_stub = SystemTimeSourceStub::new_set(Self::time_at_hour(0));
        let base_use_case_harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .with_maybe_permission_checker(Some(MockDatasetPermissionChecker::denying_ids(
                    denied_ids,
                )))
                .with_maybe_mock_did_generator(Some(MockDidGenerator::predefined_dataset_ids(
                    vec![foo_id.clone(), bar_id.clone()],
                )))
                .with_system_time_source_stub(system_time_source_stub.clone()),
        );

        let reported_heads = ReportedHeads::default();
        let executed = Arc::new(Mutex::new(Vec::new()));

        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add::<TransformJobImpl>()
            .add::<TransformPlannerImpl>()
            .add_value(Self::recording_executor(
                reported_heads.clone(),
                executed.clone(),
            ))
            .bind::<dyn TransformExecutor, MockTransformExecutor>();
        let catalog = b.build();

        let foo_alias = BaseRepoHarness::alias("foo");
        let foo = base_use_case_harness.create_root_dataset(&foo_alias).await;
        base_use_case_harness
            .append_schema_and_watermark(&foo, Self::time_at_hour(0))
            .await;
        let bar = base_use_case_harness
            .create_derived_dataset(
                &BaseRepoHarness::alias("bar"),
                vec![foo_alias.as_local_ref()],
            )
            .await;

        Self {
            base_use_case_harness,
            system_time_source_stub,
            transform_planner: catalog.get_one().unwrap(),
            job: catalog.get_one().unwrap(),
            reported_heads,
            executed,
            foo,
            bar,
        }
    }

    fn recording_executor(
        reported_heads: ReportedHeads,
        executed: Arc<Mutex<Vec<TransformPlanPayload>>>,
    ) -> MockTransformExecutor {
        let mut executor = MockTransformExecutor::new();
        executor
            .expect_execute_transform()
            .withf(|_, _, operation_id, _| operation_id == Self::OPERATION_ID)
            .returning(move |target, plan, _, _| {
                executed
                    .lock()
                    .unwrap()
                    .push(TransformPlanPayload::from_request(&plan.request));
                let (old_head, new_head) = reported_heads.get();
                let result = TransformResult::Updated {
                    old_head,
                    new_head,
                    new_offset_interval: None,
                    increment: MockTransformExecutor::REPORTED_INCREMENT,
                };
                (target, Ok(result))
            });
        executor
    }

    fn time_at_hour(hour: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2050, 1, 1, hour, 0, 0).unwrap()
    }

    fn advance_clock(&self) {
        self.system_time_source_stub.set(Self::time_at_hour(1));
    }

    /// Appends the block the engine run will report, without moving `HEAD`;
    /// returns the heads before and after the transform
    async fn prepare_new_head(&self) -> (odf::Multihash, odf::Multihash) {
        let old_head = self.get_head(&self.bar).await;
        let new_head = self
            .append_unreferenced_block(&self.bar, "transformed")
            .await;
        self.reported_heads.set(&old_head, &new_head);
        (old_head, new_head)
    }

    async fn run(
        &self,
        maybe_stored_plan: Option<TransformPlanPayload>,
        hooks: &RecordingHooks<TransformPlanPayload>,
    ) -> Result<TransformResult, TransformJobError> {
        let attempt = TransformJobAttempt {
            operation_id: Self::OPERATION_ID.to_string(),
            maybe_stored_plan,
            hooks,
        };
        self.job.run(&self.bar.dataset_handle, None, attempt).await
    }

    /// Plans the engine ran
    fn executed(&self) -> Vec<TransformPlanPayload> {
        self.executed.lock().unwrap().clone()
    }

    async fn assert_transforms_by(
        &self,
        stored_plan: TransformPlanPayload,
        expected_plan: TransformPlanPayload,
    ) {
        let (_, new_head) = self.prepare_new_head().await;

        let hooks = RecordingHooks::default();
        let result = self.run(Some(stored_plan), &hooks).await;

        assert_matches!(result, Ok(TransformResult::Updated { .. }));
        assert_eq!(hooks.planned(), vec![expected_plan.clone()]);
        assert_eq!(self.executed(), vec![expected_plan]);
        assert_eq!(self.get_head(&self.bar).await, new_head);
    }

    fn assert_nothing_done(&self, hooks: &RecordingHooks<TransformPlanPayload>) {
        assert_eq!(hooks.planned(), vec![]);
        assert_eq!(self.executed(), vec![]);
        assert_eq!(hooks.committed(), vec![]);
    }

    /// The plan of the next transform at the current heads and time, made
    /// without the job
    async fn elaborate(&self) -> TransformPlanPayload {
        match self
            .transform_planner
            .elaborate_transform(ResolvedDataset::from_created(&self.bar))
            .await
            .unwrap()
        {
            TransformElaboration::Elaborated(plan) => {
                TransformPlanPayload::from_request(&plan.request)
            }
            TransformElaboration::UpToDate { .. } => {
                panic!("Expected the transform to be elaborated")
            }
        }
    }

    /// Transforms everything in `foo` the way a concurrent writer would
    async fn transform_concurrently(&self) {
        let query_input = odf::metadata::ExecuteTransformInput {
            dataset_id: self.foo.dataset_handle.id.clone(),
            prev_block_hash: None,
            new_block_hash: Some(self.get_head(&self.foo).await),
            prev_offset: None,
            new_offset: None,
        };
        let chain = self.bar.dataset.as_metadata_chain();
        for event in [
            odf::MetadataEvent::SetDataSchema(MetadataFactory::set_data_schema().build()),
            odf::MetadataEvent::ExecuteTransform(
                MetadataFactory::execute_transform()
                    .push_query_input(query_input)
                    .new_watermark(Some(Self::time_at_hour(0)))
                    .build(),
            ),
        ] {
            let head = self.get_head(&self.bar).await;
            let head_block = chain.get_block(&head).await.unwrap();
            chain
                .append(
                    MetadataFactory::metadata_block(event)
                        .prev(&head, head_block.sequence_number)
                        .system_time(Self::time_at_hour(0))
                        .build(),
                    odf::dataset::AppendOpts::default(),
                )
                .await
                .unwrap();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
