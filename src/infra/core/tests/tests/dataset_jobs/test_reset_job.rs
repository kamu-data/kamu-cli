// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use job_hooks::JobHookError;
use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu::*;
use kamu_core::*;
use kamu_datasets::{
    CreateDatasetResult,
    DatasetPermission,
    MockDatasetPermissionChecker,
    ResolvedDataset,
};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::{assert_eq, assert_matches};

use super::recording_hooks::RecordingHooks;
use super::switched_transform::SwitchedTransform;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_success() {
    let alias_foo = BaseRepoHarness::alias("foo");
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();

    let harness = ResetJobHarness::new(
        MockDatasetPermissionChecker::new().expect_authorize_for(
            DatasetPermission::Maintain,
            &dataset_id_foo,
            1,
            true,
        ),
        MockDidGenerator::predefined_dataset_ids(vec![dataset_id_foo]),
    );

    let foo = harness.create_root_dataset(&alias_foo).await;
    foo.dataset
        .commit_event(
            odf::MetadataEvent::SetInfo(MetadataFactory::set_info().description("test").build()),
            odf::dataset::CommitOpts::default(),
        )
        .await
        .unwrap();

    assert_eq!(
        harness
            .num_blocks(ResolvedDataset::from_created(&foo))
            .await,
        3
    );

    let reset_result = harness
        .job
        .run(
            &foo.handle,
            Some(&foo.head),
            None,
            ResetJobAttempt::untracked(),
        )
        .await
        .unwrap();

    assert_eq!(reset_result.new_head, foo.head);
    assert_eq!(
        harness
            .num_blocks(ResolvedDataset::from_created(&foo))
            .await,
        2
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_try_reset_not_found_dataset() {
    let not_found_dataset_handle =
        odf::metadata::testing::handle(&"user", &"not-found-dataset", odf::DatasetKind::Root);

    let harness = ResetJobHarness::new(
        MockDatasetPermissionChecker::new().expect_authorize_for_not_found(
            DatasetPermission::Maintain,
            &not_found_dataset_handle.did,
            1,
        ),
        MockDidGenerator::new(),
    );

    assert_matches!(
        harness
            .job
            .run(&not_found_dataset_handle, None, None, ResetJobAttempt::untracked())
            .await,
        Err(ResetError::NotFound(e))
            if e.dataset_ref == not_found_dataset_handle.as_local_ref()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_dataset_unauthorized() {
    let alias_foo = BaseRepoHarness::alias("foo");
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();

    let harness = ResetJobHarness::new(
        MockDatasetPermissionChecker::new().expect_denied_but_readable(
            DatasetPermission::Maintain,
            &dataset_id_foo,
            1,
        ),
        MockDidGenerator::predefined_dataset_ids(vec![dataset_id_foo]),
    );

    let foo = harness.create_root_dataset(&alias_foo).await;

    assert_matches!(
        harness
            .job
            .run(
                &foo.handle,
                Some(&foo.head),
                None,
                ResetJobAttempt::untracked()
            )
            .await,
        Err(ResetError::Access(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_reports_the_heads_it_commits() {
    let (harness, foo, old_head) = ResetJobHarness::with_two_heads().await;
    let hooks = RecordingHooks::default();

    let result = harness.reset_to(&foo, &foo.head, &hooks).await.unwrap();

    assert_eq!(
        result,
        ResetResult {
            old_head: Some(old_head.clone()),
            new_head: foo.head.clone(),
        }
    );
    assert_eq!(hooks.committed(), vec![(old_head, foo.head.clone())]);
    assert_eq!(harness.get_head(&foo).await, foo.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_to_the_current_head_commits_nothing() {
    let (harness, foo, head) = ResetJobHarness::with_two_heads().await;
    let hooks = RecordingHooks::default();

    let result = harness.reset_to(&foo, &head, &hooks).await.unwrap();

    assert!(result.is_unchanged(), "{result:?}");
    assert_eq!(hooks.committed(), vec![]);
    assert_eq!(harness.get_head(&foo).await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_reset_ended_by_its_hook_leaves_the_head() {
    let (harness, foo, head) = ResetJobHarness::with_two_heads().await;

    assert_matches!(
        harness
            .reset_to(&foo, &foo.head, &RecordingHooks::stopping_on_commit())
            .await,
        Err(ResetError::Hook(JobHookError::Stopped))
    );
    assert_eq!(harness.get_head(&foo).await, head);

    // Only the whole job can be redone, which is up to its caller
    let hooks = RecordingHooks::interrupting_commits(1);
    assert_matches!(
        harness.reset_to(&foo, &foo.head, &hooks).await,
        Err(ResetError::Hook(JobHookError::Interrupted))
    );
    assert_eq!(hooks.committed().len(), 1);
    assert_eq!(harness.get_head(&foo).await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_reset_to_an_older_transform_needs_its_inputs_readable() {
    let (base_use_case_harness, SwitchedTransform { foo, baz }) = SwitchedTransform::create().await;
    let harness = ResetJobHarness::from_base(base_use_case_harness);
    let head = harness.get_head(&baz).await;
    let hooks = RecordingHooks::default();

    assert_matches!(
        harness.reset_to(&baz, &baz.head, &hooks).await,
        Err(ResetError::Access(odf::AccessError::Unauthorized(_)))
    );
    assert_eq!(hooks.committed(), vec![]);
    assert_eq!(harness.get_head(&baz).await, head);

    // An input the node does not have is no obstacle
    harness.delete_dataset(&foo).await;
    harness.reset_to(&baz, &baz.head, &hooks).await.unwrap();
    assert_eq!(harness.get_head(&baz).await, baz.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct ResetJobHarness {
    base_use_case_harness: BaseUseCaseHarness,
    job: Arc<dyn ResetJob>,
}

impl ResetJobHarness {
    fn new(
        mock_dataset_permission_checker: MockDatasetPermissionChecker,
        mock_did_generator: MockDidGenerator,
    ) -> Self {
        let base_use_case_harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .with_maybe_permission_checker(Some(mock_dataset_permission_checker))
                .with_maybe_mock_did_generator(Some(mock_did_generator)),
        );
        Self::from_base(base_use_case_harness)
    }

    fn from_base(base_use_case_harness: BaseUseCaseHarness) -> Self {
        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add::<ResetJobImpl>()
            .add::<ResetPlannerImpl>()
            .add::<ResetExecutorImpl>();
        let catalog = b.build();

        let job = catalog.get_one::<dyn ResetJob>().unwrap();

        Self {
            base_use_case_harness,
            job,
        }
    }

    /// `foo` at the head returned, one block after the one it was created with
    async fn with_two_heads() -> (Self, CreateDatasetResult, odf::Multihash) {
        let harness = Self::new(
            MockDatasetPermissionChecker::allowing(),
            MockDidGenerator::predefined_dataset_ids(vec![
                odf::DatasetID::new_generated_ed25519().1,
            ]),
        );
        let foo = harness
            .create_root_dataset(&BaseRepoHarness::alias("foo"))
            .await;
        let head = harness.move_head_concurrently(&foo).await;
        (harness, foo, head)
    }

    async fn reset_to(
        &self,
        target: &CreateDatasetResult,
        new_head: &odf::Multihash,
        hooks: &RecordingHooks<()>,
    ) -> Result<ResetResult, ResetError> {
        let attempt = ResetJobAttempt {
            hooks,
            ..ResetJobAttempt::untracked()
        };
        self.job
            .run(&target.dataset_handle, Some(new_head), None, attempt)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
