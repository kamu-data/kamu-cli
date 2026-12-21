// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use job_hooks::{JobHookError, MAX_INTERRUPTED_TRIES};
use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu::*;
use kamu_accounts::DEFAULT_ACCOUNT_NAME;
use kamu_core::testing::ReportedHeads;
use kamu_core::*;
use kamu_datasets::{
    CreateDatasetResult,
    DatasetPermission,
    MockDatasetPermissionChecker,
    ResolvedDataset,
};
use pretty_assertions::{assert_eq, assert_matches};

use super::recording_hooks::RecordingHooks;
use crate::utils::RecordingListener;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_try_compact_not_found_dataset() {
    let not_found_dataset_handle =
        odf::metadata::testing::handle(&"user", &"not-found-dataset", odf::DatasetKind::Root);

    let harness = CompactionJobHarness::new(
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
            .run(
                &not_found_dataset_handle,
                CompactionOptions::default(),
                None,
                CompactionJobAttempt::untracked(),
            )
            .await,
        Err(CompactionError::NotFound(e))
            if e.dataset_ref == not_found_dataset_handle.as_local_ref()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_unauthorized() {
    for (operation, options) in CompactionJobHarness::compact_and_reset_to_metadata() {
        let alias_foo = BaseRepoHarness::alias("foo");
        let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();

        let harness = CompactionJobHarness::new(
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
                .compact_dataset_with(ResolvedDataset::from_created(&foo), options)
                .await,
            Err(CompactionError::Access(_)),
            "{operation}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_commits_head() {
    for (operation, options) in CompactionJobHarness::compact_and_reset_to_metadata() {
        let (harness, foo, compacted_head) =
            CompactionJobHarness::new_compacting_new_root(&BaseRepoHarness::alias("foo")).await;

        let (result, events) = harness
            .compact_dataset_recording(ResolvedDataset::from_created(&foo), options)
            .await;
        assert_matches!(
            result,
            Ok(CompactionResult::Success {
                old_head,
                new_head,
                ..
            }) if old_head == foo.head && new_head == compacted_head,
            "{operation}"
        );
        assert_eq!(harness.get_head(&foo).await, compacted_head, "{operation}");
        assert_eq!(events, vec!["begin", "success"], "{operation}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_ref_moved_concurrently() {
    let (harness, foo, _) =
        CompactionJobHarness::new_compacting_new_root(&BaseRepoHarness::alias("foo")).await;
    let concurrent_head = harness.move_head_concurrently(&foo).await;

    let (result, events) = harness
        .compact_dataset_recording(
            ResolvedDataset::from_created(&foo),
            CompactionOptions::default(),
        )
        .await;
    assert_matches!(
        result,
        Err(CompactionError::RefCASFailed(odf::dataset::RefCASError {
            expected: Some(expected),
            actual: Some(actual),
            ..
        })) if expected == foo.head && actual == concurrent_head
    );
    assert_eq!(harness.get_head(&foo).await, concurrent_head);
    // The executor succeeded, but nothing is reported as compacted before the
    // new `HEAD` is set
    assert_eq!(events, vec!["begin", "error"]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_calls_hooks() {
    for (operation, options) in CompactionJobHarness::compact_and_reset_to_metadata() {
        let (harness, foo, compacted_head) =
            CompactionJobHarness::new_compacting_new_root(&BaseRepoHarness::alias("foo")).await;

        let hooks = RecordingHooks::default();
        let result = harness
            .compact_dataset_with_hooks(&foo, options, &hooks)
            .await;

        assert_matches!(result, Ok(CompactionResult::Success { .. }), "{operation}");
        assert_eq!(
            hooks.planned(),
            vec![CompactionPlanPayload {
                dataset_id: foo.dataset_handle.id.clone(),
                old_block_hash: foo.head.clone(),
                old_num_blocks: 2,
                new_num_blocks: 2,
            }],
            "{operation}"
        );
        assert_eq!(
            hooks.committed(),
            vec![(foo.head.clone(), compacted_head)],
            "{operation}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_with_nothing_to_do_calls_no_commit_hook() {
    let (harness, foo) =
        CompactionJobHarness::new_with_root(&BaseRepoHarness::alias("foo"), None).await;

    let hooks = RecordingHooks::default();
    let result = harness
        .compact_dataset_with_hooks(&foo, CompactionOptions::default(), &hooks)
        .await;

    assert_matches!(result, Ok(CompactionResult::NothingToDo));
    assert_eq!(hooks.planned().len(), 1);
    assert_eq!(hooks.committed(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_redoes_interrupted_commit_without_another_merge() {
    let (harness, foo, compacted_head) =
        CompactionJobHarness::new_compacting_new_root(&BaseRepoHarness::alias("foo")).await;

    let hooks = RecordingHooks::interrupting_commits(2);
    let result = harness
        .compact_dataset_with_hooks(&foo, CompactionOptions::default(), &hooks)
        .await;

    // The mock executor accepts one merge only
    assert_matches!(result, Ok(CompactionResult::Success { .. }));
    assert_eq!(hooks.committed().len(), 3);
    assert_eq!(harness.get_head(&foo).await, compacted_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_fails_when_every_commit_is_interrupted() {
    let (harness, foo, _) =
        CompactionJobHarness::new_compacting_new_root(&BaseRepoHarness::alias("foo")).await;

    let hooks = RecordingHooks::interrupting_commits(usize::MAX);
    let result = harness
        .compact_dataset_with_hooks(&foo, CompactionOptions::default(), &hooks)
        .await;

    // Not an interruption, after which the caller would run the job again
    assert_matches!(result, Err(CompactionError::Internal(_)));
    assert_eq!(hooks.committed().len(), MAX_INTERRUPTED_TRIES);
    assert_eq!(harness.get_head(&foo).await, foo.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_stopped_when_planned() {
    let must_not_merge = MockCompactionExecutor::new();
    let (harness, foo) =
        CompactionJobHarness::new_with_root(&BaseRepoHarness::alias("foo"), Some(must_not_merge))
            .await;

    let hooks = RecordingHooks::stopping_when_planned();
    let result = harness
        .compact_dataset_with_hooks(&foo, CompactionOptions::default(), &hooks)
        .await;

    assert_matches!(result, Err(CompactionError::Hook(JobHookError::Stopped)));
    assert_eq!(harness.get_head(&foo).await, foo.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compact_dataset_stopped_on_commit() {
    let (harness, foo, _) =
        CompactionJobHarness::new_compacting_new_root(&BaseRepoHarness::alias("foo")).await;

    let hooks = RecordingHooks::stopping_on_commit();
    let result = harness
        .compact_dataset_with_hooks(&foo, CompactionOptions::default(), &hooks)
        .await;

    assert_matches!(result, Err(CompactionError::Hook(JobHookError::Stopped)));
    assert_eq!(harness.get_head(&foo).await, foo.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct CompactionJobHarness {
    base_use_case_harness: BaseUseCaseHarness,
    job: Arc<dyn CompactionJob>,
}

impl CompactionJobHarness {
    fn new(
        mock_dataset_permission_checker: MockDatasetPermissionChecker,
        mock_did_generator: MockDidGenerator,
    ) -> Self {
        Self::build(mock_dataset_permission_checker, mock_did_generator, None)
    }

    /// Creates root `alias`, permitted to maintain once. Without a mock the real
    /// executor runs
    async fn new_with_root(
        alias: &odf::DatasetAlias,
        maybe_mock_compaction_executor: Option<MockCompactionExecutor>,
    ) -> (Self, CreateDatasetResult) {
        let (_, dataset_id) = odf::DatasetID::new_generated_ed25519();
        let harness = Self::build(
            MockDatasetPermissionChecker::new().expect_authorize_for(
                DatasetPermission::Maintain,
                &dataset_id,
                1,
                true,
            ),
            MockDidGenerator::predefined_dataset_ids(vec![dataset_id]),
            maybe_mock_compaction_executor,
        );
        let created = harness.create_root_dataset(alias).await;
        (harness, created)
    }

    /// Creates root `alias`, permitted to maintain, and expects one
    /// compaction of it reporting a new head, appended unreferenced; returns
    /// the dataset and that head
    async fn new_compacting_new_root(
        alias: &odf::DatasetAlias,
    ) -> (Self, CreateDatasetResult, odf::Multihash) {
        let reported_heads = ReportedHeads::default();
        let (harness, created) = Self::new_with_root(
            alias,
            Some(
                MockCompactionExecutor::new()
                    .make_expect_compaction_success(alias.clone(), reported_heads.clone()),
            ),
        )
        .await;
        let compacted_head = harness
            .append_unreferenced_block(&created, "compacted")
            .await;
        reported_heads.set(&created.head, &compacted_head);
        (harness, created, compacted_head)
    }

    fn build(
        mock_dataset_permission_checker: MockDatasetPermissionChecker,
        mock_did_generator: MockDidGenerator,
        maybe_mock_compaction_executor: Option<MockCompactionExecutor>,
    ) -> Self {
        let base_use_case_harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .with_maybe_permission_checker(Some(mock_dataset_permission_checker))
                .with_maybe_mock_did_generator(Some(mock_did_generator)),
        );

        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add::<CompactionJobImpl>()
            .add::<CompactionPlannerImpl>()
            .add_value(EngineConfigDatafusionEmbeddedCompaction::default())
            .add::<ObjectStoreRegistryImpl>();
        if let Some(mock_compaction_executor) = maybe_mock_compaction_executor {
            b.add_value(mock_compaction_executor)
                .bind::<dyn CompactionExecutor, MockCompactionExecutor>();
        } else {
            b.add::<CompactionExecutorImpl>();
        }
        let catalog = b.build();

        let job = catalog.get_one::<dyn CompactionJob>().unwrap();

        Self {
            base_use_case_harness,
            job,
        }
    }

    /// Both operations the job runs: a compaction and a reset to
    /// metadata only
    fn compact_and_reset_to_metadata() -> [(&'static str, CompactionOptions); 2] {
        [
            ("compact", CompactionOptions::default()),
            (
                "reset to metadata",
                CompactionOptions {
                    keep_metadata_only: true,
                    ..CompactionOptions::default()
                },
            ),
        ]
    }

    async fn compact_dataset_with(
        &self,
        target: ResolvedDataset,
        options: CompactionOptions,
    ) -> Result<CompactionResult, CompactionError> {
        self.job
            .run(
                target.get_handle(),
                options,
                None,
                CompactionJobAttempt::untracked(),
            )
            .await
    }

    async fn compact_dataset_with_hooks(
        &self,
        target: &CreateDatasetResult,
        options: CompactionOptions,
        hooks: &RecordingHooks<CompactionPlanPayload>,
    ) -> Result<CompactionResult, CompactionError> {
        let attempt = CompactionJobAttempt {
            operation_id: "attempt-1".to_string(),
            maybe_stored_plan: None,
            hooks,
        };
        self.job
            .run(&target.dataset_handle, options, None, attempt)
            .await
    }

    async fn compact_dataset_recording(
        &self,
        target: ResolvedDataset,
        options: CompactionOptions,
    ) -> (Result<CompactionResult, CompactionError>, Vec<&'static str>) {
        let listener = Arc::new(RecordingListener::default());
        let result = self
            .job
            .run(
                target.get_handle(),
                options,
                Some(listener.clone()),
                CompactionJobAttempt::untracked(),
            )
            .await;
        (result, listener.events())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
