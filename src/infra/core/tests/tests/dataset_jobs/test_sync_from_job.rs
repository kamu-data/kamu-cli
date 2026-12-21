// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use job_hooks::JobHookError;
use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu::*;
use kamu_core::*;
use kamu_datasets::{
    CreateDatasetError,
    CreateDatasetResult,
    CreateDatasetUseCase,
    CreateDatasetUseCaseOptions,
    DatasetPermission,
    MockDatasetPermissionChecker,
};
use odf::metadata::AsTypedBlock as _;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::{assert_eq, assert_matches};

use super::recording_hooks::RecordingHooks;
use super::switched_transform::SwitchedTransform;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_into_existing_dataset_unauthorized() {
    let harness = SyncFromJobHarness::denying_write_on_foo();
    let foo = harness.create_foo().await;

    assert_matches!(
        harness.pull_into(PullLocalTarget::existing(foo)).await,
        Err(SyncFromJobError::Sync(SyncError::Access(_)))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A pull planned to create the dataset finds it created by the time the job
/// runs: moving its `HEAD` needs the same right as for any existing dataset
#[tokio::test]
async fn test_sync_into_dataset_created_since_planning_unauthorized() {
    let harness = SyncFromJobHarness::denying_write_on_foo();
    let foo = harness.create_foo().await;

    assert_matches!(
        harness
            .pull_into(PullLocalTarget::to_create(foo.alias().into()))
            .await,
        Err(SyncFromJobError::Sync(SyncError::Access(_)))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_pull_that_activates_a_transform_needs_its_inputs_readable() {
    let (harness, SwitchedTransform { foo, baz }) =
        SyncFromJobHarness::with_switched_transform().await;
    let head = harness.get_head(&baz).await;
    let target = PullLocalTarget::existing(baz.dataset_handle.clone());

    assert_matches!(
        harness.pull_into(target.clone()).await,
        Err(SyncFromJobError::Sync(SyncError::Access(
            odf::AccessError::Unauthorized(_)
        )))
    );
    assert_eq!(harness.get_head(&baz).await, head);

    // An input the node does not have is no obstacle
    harness.delete_dataset(&foo).await;
    harness.pull_into(target).await.unwrap();
    assert_eq!(harness.get_head(&baz).await, baz.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_a_pull_that_creates_a_derivative_needs_its_inputs_readable() {
    let (harness, SwitchedTransform { foo, .. }) =
        SyncFromJobHarness::with_switched_transform().await;
    let target = PullLocalTarget::to_create(BaseRepoHarness::alias("pulled"));

    assert_matches!(
        harness.pull_into(target.clone()).await,
        Err(SyncFromJobError::Sync(SyncError::Access(
            odf::AccessError::Unauthorized(_)
        )))
    );

    harness.delete_dataset(&foo).await;
    harness.pull_into(target).await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_reports_the_expected_head_and_the_commit() {
    let (harness, SwitchedTransform { foo, baz }) =
        SyncFromJobHarness::with_switched_transform().await;
    harness.delete_dataset(&foo).await;
    let old_head = harness.get_head(&baz).await;

    let hooks = RecordingHooks::default();
    let result = harness
        .pull_with(
            PullLocalTarget::existing(baz.dataset_handle.clone()),
            &hooks,
        )
        .await;

    assert_matches!(result, Ok(SyncResult::Updated { .. }));
    assert_eq!(
        hooks.planned(),
        vec![SyncFromPlanPayload {
            expected_head: Some(old_head.clone()),
        }]
    );
    assert_eq!(hooks.committed(), vec![(old_head, baz.head.clone())]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_redoes_interrupted_commit_without_another_transfer() {
    let (harness, SwitchedTransform { foo, baz }) =
        SyncFromJobHarness::with_switched_transform().await;
    harness.delete_dataset(&foo).await;

    for target in [
        PullLocalTarget::existing(baz.dataset_handle.clone()),
        PullLocalTarget::to_create(BaseRepoHarness::alias("pulled")),
    ] {
        let hooks = RecordingHooks::interrupting_commits(2);
        let transfers_before = harness.num_transfers();

        assert_matches!(
            harness.pull_with(target, &hooks).await,
            Ok(SyncResult::Updated { .. })
        );
        assert_eq!(hooks.committed().len(), 3);
        assert_eq!(harness.num_transfers(), transfers_before + 1);
    }
    assert_eq!(harness.get_head(&baz).await, baz.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_stopped_or_interrupted_too_often_commits_nothing() {
    let (harness, SwitchedTransform { foo, baz }) =
        SyncFromJobHarness::with_switched_transform().await;
    harness.delete_dataset(&foo).await;
    let old_head = harness.get_head(&baz).await;
    let target = PullLocalTarget::existing(baz.dataset_handle.clone());

    let hooks = RecordingHooks::stopping_when_planned();
    assert_matches!(
        harness.pull_with(target.clone(), &hooks).await,
        Err(SyncFromJobError::Hook(JobHookError::Stopped))
    );
    assert_eq!(harness.num_transfers(), 0);

    let hooks = RecordingHooks::stopping_on_commit();
    assert_matches!(
        harness.pull_with(target.clone(), &hooks).await,
        Err(SyncFromJobError::Hook(JobHookError::Stopped))
    );

    // Not an interruption, after which the caller would run the job again
    let hooks = RecordingHooks::interrupting_commits(usize::MAX);
    assert_matches!(
        harness.pull_with(target, &hooks).await,
        Err(SyncFromJobError::Sync(SyncError::Internal(_)))
    );
    assert_eq!(harness.get_head(&baz).await, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct SyncFromJobHarness {
    base_use_case_harness: BaseUseCaseHarness,
    job: Arc<dyn SyncFromJob>,
    alias_foo: odf::DatasetAlias,
    num_transfers: Arc<AtomicUsize>,
}

impl SyncFromJobHarness {
    /// A transfer fails the test
    fn denying_write_on_foo() -> Self {
        let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();

        let base_use_case_harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .with_maybe_permission_checker(Some(
                    MockDatasetPermissionChecker::new().expect_denied_but_readable(
                        DatasetPermission::Write,
                        &dataset_id_foo,
                        1,
                    ),
                ))
                .with_maybe_mock_did_generator(Some(MockDidGenerator::predefined_dataset_ids(
                    vec![dataset_id_foo],
                ))),
        );

        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add_value(MockSyncService::new())
            .bind::<dyn SyncService, MockSyncService>();
        Self::from_builder(base_use_case_harness, b, Arc::default())
    }

    /// Each pull transfers up to the block of `baz` whose transform reads `foo`,
    /// also when it creates another dataset
    async fn with_switched_transform() -> (Self, SwitchedTransform) {
        let (base_use_case_harness, switched) = SwitchedTransform::create().await;

        let new_head = switched.baz.head.clone();
        let num_transfers = Arc::new(AtomicUsize::new(0));
        let counted_transfers = num_transfers.clone();
        let mut mock_sync_service = MockSyncService::new();
        mock_sync_service
            .expect_sync_from()
            .returning(move |request, _, _| {
                counted_transfers.fetch_add(1, Ordering::Relaxed);
                Ok(SyncFromTransfer::Transferred(SyncFromTransferred {
                    target: Self::transferred_target(request.dst),
                    new_head: new_head.clone(),
                    num_blocks: 1,
                    increment: MockSyncService::REPORTED_INCREMENT,
                }))
            });

        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add_value(mock_sync_service)
            .bind::<dyn SyncService, MockSyncService>()
            .add_value(StubCreateDatasetUseCase {
                handle: switched.baz.dataset_handle.clone(),
                dataset: switched.baz.dataset.clone(),
            })
            .bind::<dyn CreateDatasetUseCase, StubCreateDatasetUseCase>();

        (
            Self::from_builder(base_use_case_harness, b, num_transfers),
            switched,
        )
    }

    fn from_builder(
        base_use_case_harness: BaseUseCaseHarness,
        mut b: dill::CatalogBuilder,
        num_transfers: Arc<AtomicUsize>,
    ) -> Self {
        let catalog = b.add::<SyncFromJobImpl>().build();
        Self {
            base_use_case_harness,
            job: catalog.get_one().unwrap(),
            alias_foo: BaseRepoHarness::alias("foo"),
            num_transfers,
        }
    }

    fn transferred_target(dst: SyncFromTarget) -> SyncFromTransferredTarget {
        match dst {
            SyncFromTarget::Existing {
                dataset,
                expected_head,
            } => SyncFromTransferredTarget::Existing {
                dataset,
                expected_head,
            },
            SyncFromTarget::New(alias) => {
                let block = MetadataFactory::metadata_block(
                    MetadataFactory::seed(odf::DatasetKind::Derivative).build(),
                )
                .build();
                SyncFromTransferredTarget::New {
                    alias,
                    seed_block_bytes: BaseRepoHarness::serialize_block(&block).1,
                    seed_block: block.into_typed().unwrap(),
                    visibility: odf::DatasetVisibility::Private,
                }
            }
        }
    }

    async fn create_foo(&self) -> odf::DatasetHandle {
        self.create_root_dataset(&self.alias_foo).await.handle
    }

    fn num_transfers(&self) -> usize {
        self.num_transfers.load(Ordering::Relaxed)
    }

    async fn pull_into(&self, target: PullLocalTarget) -> Result<SyncResult, SyncFromJobError> {
        self.pull_with(target, &RecordingHooks::default()).await
    }

    async fn pull_with(
        &self,
        target: PullLocalTarget,
        hooks: &RecordingHooks<SyncFromPlanPayload>,
    ) -> Result<SyncResult, SyncFromJobError> {
        let remote_ref = odf::DatasetRefRemote::Alias(odf::DatasetAliasRemote {
            repo_name: odf::RepoName::new_unchecked("remote"),
            account_name: None,
            dataset_name: self.alias_foo.dataset_name.clone(),
        });
        self.job
            .run(
                &target,
                &remote_ref,
                &odf::dataset::RemoteAccess::Node,
                SyncOptions::default(),
                None,
                SyncFromJobAttempt {
                    operation_id: "attempt".to_string(),
                    maybe_stored_plan: None,
                    hooks,
                },
            )
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Answers with a dataset that is already stored, at the requested head
struct StubCreateDatasetUseCase {
    handle: odf::DatasetHandle,
    dataset: Arc<dyn odf::Dataset>,
}

#[async_trait::async_trait]
impl CreateDatasetUseCase for StubCreateDatasetUseCase {
    async fn execute(
        &self,
        _dataset_alias: &odf::DatasetAlias,
        _seed_block: odf::MetadataBlockTyped<odf::metadata::Seed>,
        options: CreateDatasetUseCaseOptions,
    ) -> Result<CreateDatasetResult, CreateDatasetError> {
        Ok(CreateDatasetResult::new(
            self.handle.clone(),
            self.dataset.clone(),
            options.initial_head.unwrap(),
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
