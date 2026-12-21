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
use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu::*;
use kamu_adapter_task_dataset::{
    DatasetInconsistency,
    TaskDefinitionDatasetVerify,
    TaskErrorDatasetVerify,
    TaskResultDatasetVerify,
    VerificationFailed,
    VerificationProblem,
    VerifyDatasetTaskRunner,
    VerifyResultPayload,
};
use kamu_datasets::CreateDatasetResult;
use kamu_task_system::{TaskDefinition, TaskError, TaskOutcome, TaskRunner};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use time_source::SystemTimeSourceStub;

use crate::tests::utils::{EngineScript, ScriptedEngineProvisioner};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verification_records_what_it_verified() {
    let harness = VerifyDatasetTaskRunnerHarness::new();
    let foo = harness.create_foo().await;
    let bar = harness
        .create_derived_dataset(
            &BaseRepoHarness::alias("bar"),
            vec![foo.dataset_handle.as_local_ref()],
        )
        .await;
    harness
        .append_event(&foo, MetadataFactory::set_data_schema().build().into())
        .await;
    harness.append_transform_of(&bar, &foo).await;

    for (created, replay_transform) in [(&foo, false), (&bar, false), (&bar, true)] {
        let outcome = harness.run_verify(created, replay_transform).await;

        assert_eq!(
            TaskOutcome::Success(
                TaskResultDatasetVerify {
                    verify_result: VerifyResultPayload {
                        verified_head: harness.get_head(created).await,
                        replayed_transform: replay_transform,
                    },
                }
                .into_task_result()
            ),
            outcome
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verification_of_inconsistent_dataset_fails_with_the_problem() {
    let harness = VerifyDatasetTaskRunnerHarness::new();
    let foo = harness.create_foo().await;
    harness.append_data_without_its_file(&foo).await;

    let outcome = harness.run_verify(&foo, false).await;

    assert_eq!(
        TaskOutcome::Failed(
            TaskErrorDatasetVerify::Inconsistent(DatasetInconsistency {
                message: "A data file of the dataset is missing or does not match its block"
                    .to_string(),
                details: VerificationFailed {
                    problem: VerificationProblem::DataDoesNotMatchMetadata,
                    block_hash: harness.get_head(&foo).await,
                },
            })
            .into_task_error()
        ),
        outcome
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verification_of_dataset_deleted_after_planning_fails_unrecoverably() {
    let harness = VerifyDatasetTaskRunnerHarness::new();
    let foo = harness.create_foo().await;
    harness.delete_dataset(&foo).await;

    let outcome = harness.run_verify(&foo, false).await;

    assert_eq!(
        TaskOutcome::Failed(TaskError::general(
            "A dataset that the task needs does not exist, or the task may not use it",
            false
        )),
        outcome
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct VerifyDatasetTaskRunnerHarness {
    base_use_case_harness: BaseUseCaseHarness,
    runner: Arc<dyn TaskRunner>,
}

impl VerifyDatasetTaskRunnerHarness {
    /// Tasks run as the node, which may run every operation
    fn new() -> Self {
        // A fixed time: the scripted engine sets the watermark to the time of the block
        let base_use_case_harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .as_task_node()
                .with_system_time_source_stub(SystemTimeSourceStub::new_set(Utc::now())),
        );

        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add::<VerifyDatasetTaskRunner>()
            .add::<VerifyJobImpl>()
            .add::<VerificationServiceImpl>()
            .add::<TransformPlannerImpl>()
            .add::<TransformExecutorImpl>()
            .add_value(EngineScript::default())
            .add::<ScriptedEngineProvisioner>();
        let runner = b.build().get_one::<VerifyDatasetTaskRunner>().unwrap();

        Self {
            base_use_case_harness,
            runner,
        }
    }

    async fn create_foo(&self) -> CreateDatasetResult {
        self.create_root_dataset(&BaseRepoHarness::alias("foo"))
            .await
    }

    /// Records the run of a transform that consumed all of `input`, as the
    /// scripted engine reproduces it
    async fn append_transform_of(
        &self,
        created: &CreateDatasetResult,
        input: &CreateDatasetResult,
    ) {
        self.append_event(
            created,
            MetadataFactory::execute_transform()
                .push_query_input(odf::metadata::ExecuteTransformInput {
                    dataset_id: input.dataset_handle.id.clone(),
                    prev_block_hash: None,
                    new_block_hash: Some(self.get_head(input).await),
                    prev_offset: None,
                    new_offset: None,
                })
                .new_watermark(Some(self.system_time_source().now()))
                .build()
                .into(),
        )
        .await;
    }

    async fn append_data_without_its_file(&self, created: &CreateDatasetResult) {
        self.append_event(created, MetadataFactory::set_data_schema().build().into())
            .await;
        self.append_event(
            created,
            MetadataFactory::add_data()
                .some_new_data()
                .new_watermark(Some(self.system_time_source().now()))
                .build()
                .into(),
        )
        .await;
    }

    async fn run_verify(
        &self,
        created: &CreateDatasetResult,
        replay_transform: bool,
    ) -> TaskOutcome {
        self.runner
            .run_task(TaskDefinition::new(TaskDefinitionDatasetVerify {
                target: created.dataset_handle.clone(),
                replay_transform,
            }))
            .await
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
