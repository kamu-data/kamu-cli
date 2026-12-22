// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use job_hooks::JobHookError;
use kamu::testing::{
    BaseRepoHarness,
    BaseUseCaseHarness,
    BaseUseCaseHarnessOptions,
    DummySmartTransferProtocolClient,
};
use kamu::utils::ipfs_wrapper::IpfsClient;
use kamu::utils::simple_transfer_protocol::SimpleTransferProtocol;
use kamu::*;
use kamu_core::*;
use kamu_datasets::{CreateDatasetResult, MockDatasetPermissionChecker};
use pretty_assertions::{assert_eq, assert_matches};
use url::Url;

use super::RecordingHooks;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_reports_its_plan_and_pushes_it() {
    let harness = SyncToJobHarness::new().await;
    let first_head = harness.foo.head.clone();

    let hooks = RecordingHooks::default();
    let result = harness.push(None, SyncOptions::default(), &hooks).await;
    assert_matches!(
        result,
        Ok(SyncResult::Updated { old_head: None, new_head, .. }) if new_head == first_head
    );

    let second_head = harness.move_head_concurrently(&harness.foo).await;
    let result = harness.push(None, SyncOptions::default(), &hooks).await;
    assert_matches!(
        result,
        Ok(SyncResult::Updated { old_head: Some(old_head), new_head, num_blocks: 1, .. })
            if old_head == first_head && new_head == second_head
    );

    assert_eq!(
        hooks.planned(),
        vec![
            SyncToJobHarness::plan(&first_head, None),
            SyncToJobHarness::plan(&second_head, Some(&first_head)),
        ]
    );
    assert_eq!(harness.remote_head().await, Some(second_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_of_what_the_remote_has_plans_nothing() {
    let harness = SyncToJobHarness::new().await;
    harness.push_by_earlier_attempt().await;

    let hooks = RecordingHooks::default();
    let result = harness.push(None, SyncOptions::default(), &hooks).await;

    assert_matches!(result, Ok(SyncResult::UpToDate));
    assert_eq!(hooks.planned(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_stopped_when_planned_transfers_nothing() {
    let harness = SyncToJobHarness::new().await;

    let hooks = RecordingHooks::stopping_when_planned();
    let result = harness.push(None, SyncOptions::default(), &hooks).await;

    assert_matches!(result, Err(SyncToJobError::Hook(JobHookError::Stopped)));
    assert_eq!(harness.remote_head().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_follows_its_stored_plan_after_the_source_moved() {
    let harness = SyncToJobHarness::new().await;
    let planned_head = harness.foo.head.clone();
    let stored_plan = SyncToJobHarness::plan(&planned_head, None);
    harness.move_head_concurrently(&harness.foo).await;

    let hooks = RecordingHooks::default();
    let result = harness
        .push(Some(stored_plan.clone()), SyncOptions::default(), &hooks)
        .await;

    assert_matches!(result, Ok(SyncResult::Updated { new_head, .. }) if new_head == planned_head);
    assert_eq!(hooks.planned(), vec![stored_plan]);
    assert_eq!(harness.remote_head().await, Some(planned_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_leaves_a_stored_plan_the_source_was_reset_from() {
    let harness = SyncToJobHarness::new().await;
    let first_head = harness.foo.head.clone();
    let planned_head = harness.move_head_concurrently(&harness.foo).await;
    let stored_plan = SyncToJobHarness::plan(&planned_head, None);

    // Reset behind the planned head, then diverged from it
    harness
        .move_head(&harness.foo, &planned_head, &first_head)
        .await;
    let reset_result = harness.push_following(stored_plan.clone()).await;
    let diverged_head = harness.move_head_concurrently(&harness.foo).await;
    let diverged_result = harness.push_following(stored_plan).await;

    for (result, current_head) in [(reset_result, first_head), (diverged_result, diverged_head)] {
        assert_matches!(
            result,
            Err(SyncToJobError::Sync(SyncError::RefMoved(SyncRefMovedError {
                reported: Some(e),
                ..
            }))) if e.expected.as_ref() == Some(&planned_head)
                && e.actual.as_ref() == Some(&current_head)
        );
    }
    assert_eq!(harness.remote_head().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_completed_by_an_earlier_attempt_reports_the_planned_update() {
    let harness = SyncToJobHarness::new().await;
    let pushed_head = harness.foo.head.clone();
    harness.push_by_earlier_attempt().await;

    let result = harness
        .push_following(SyncToJobHarness::plan(&pushed_head, None))
        .await;

    assert_matches!(
        result,
        Ok(SyncResult::Updated { old_head: None, new_head, .. }) if new_head == pushed_head
    );
    assert_eq!(harness.remote_head().await, Some(pushed_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_completed_by_an_earlier_attempt_needs_access() {
    let harness = SyncToJobHarness::denying_access().await;
    let pushed_head = harness.foo.head.clone();
    harness.push_by_earlier_attempt().await;

    // A dataset the principal may not read is reported as missing
    let result = harness
        .push(
            Some(SyncToJobHarness::plan(&pushed_head, None)),
            SyncOptions::default(),
            &RecordingHooks::default(),
        )
        .await;

    assert_matches!(result, Err(SyncToJobError::SourceNotFound(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_needs_access_also_to_follow_a_stored_plan() {
    let harness = SyncToJobHarness::denying_access().await;
    let stored_plan = SyncToJobHarness::plan(&harness.foo.head, None);

    // A dataset the principal may not read is reported as missing
    for maybe_stored_plan in [None, Some(stored_plan)] {
        assert_matches!(
            harness
                .push(
                    maybe_stored_plan,
                    SyncOptions::default(),
                    &RecordingHooks::default()
                )
                .await,
            Err(SyncToJobError::SourceNotFound(_))
        );
    }
    assert_eq!(harness.remote_head().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A first push may stop after the remote created the dataset from its `Seed`,
/// which the remote commits on its own
#[tokio::test]
async fn test_push_resumes_on_the_seed_it_created_at_the_remote() {
    let harness = SyncToJobHarness::new().await;
    let planned_head = harness.foo.head.clone();
    let seed = harness.create_remote_from_seed().await;

    let hooks = RecordingHooks::default();
    let result = harness
        .push(
            Some(SyncToJobHarness::plan(&planned_head, None)),
            SyncOptions::default(),
            &hooks,
        )
        .await;

    assert_matches!(
        result,
        Ok(SyncResult::Updated { old_head: Some(old_head), new_head, .. })
            if old_head == seed && new_head == planned_head
    );
    assert_eq!(
        hooks.planned(),
        vec![SyncToJobHarness::plan(&planned_head, Some(&seed))]
    );
    assert_eq!(harness.remote_head().await, Some(planned_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_leaves_a_remote_that_moved_since_it_was_planned() {
    let harness = SyncToJobHarness::new().await;
    let remote_head = harness.foo.head.clone();
    harness.push_by_earlier_attempt().await;
    let source_head = harness.move_head_concurrently(&harness.foo).await;
    let other_head = odf::Multihash::from_digest_sha3_256(b"other");

    // The plan saw no dataset at the remote, or another head
    for expected_head in [None, Some(&other_head)] {
        let result = harness
            .push(
                Some(SyncToJobHarness::plan(&source_head, expected_head)),
                SyncOptions {
                    force: true,
                    ..SyncOptions::default()
                },
                &RecordingHooks::default(),
            )
            .await;

        assert_matches!(
            result,
            Err(SyncToJobError::Sync(SyncError::RefMoved(SyncRefMovedError {
                reported: Some(e),
                ..
            }))) if e.expected.as_ref() == expected_head && e.actual.as_ref() == Some(&remote_head)
        );
    }
    assert_eq!(harness.remote_head().await, Some(remote_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_to_a_missing_remote_dataset_needs_leave_to_create_it() {
    let harness = SyncToJobHarness::new().await;
    let stored_plan = SyncToJobHarness::plan(&harness.foo.head, None);

    for maybe_stored_plan in [None, Some(stored_plan)] {
        let result = harness
            .push(
                maybe_stored_plan,
                SyncOptions {
                    create_if_not_exists: false,
                    ..SyncOptions::default()
                },
                &RecordingHooks::default(),
            )
            .await;
        assert_matches!(
            result,
            Err(SyncToJobError::Sync(SyncError::DatasetNotFound(_)))
        );
    }
}

#[tokio::test]
async fn test_push_to_local_fs_without_node_access_is_refused() {
    let harness = SyncToJobHarness::new().await;

    let hooks = RecordingHooks::default();
    let result = harness
        .push_with_access(
            None,
            SyncOptions::default(),
            &odf::dataset::RemoteAccess::anonymous(),
            &hooks,
        )
        .await;

    assert_matches!(
        result,
        Err(SyncToJobError::Sync(SyncError::UnsupportedProtocol(_)))
    );
    assert_eq!(hooks.planned(), vec![]);
    assert_eq!(harness.remote_head().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Pushes root dataset `foo` into a directory with the Simple protocol
#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct SyncToJobHarness {
    base_use_case_harness: BaseUseCaseHarness,
    catalog: dill::Catalog,
    remote_url: Url,
    foo: CreateDatasetResult,
}

impl SyncToJobHarness {
    async fn new() -> Self {
        Self::with_permissions(MockDatasetPermissionChecker::allowing()).await
    }

    async fn denying_access() -> Self {
        Self::with_permissions(MockDatasetPermissionChecker::denying()).await
    }

    async fn with_permissions(permission_checker: MockDatasetPermissionChecker) -> Self {
        let base_use_case_harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .with_maybe_permission_checker(Some(permission_checker)),
        );
        let repos_dir = base_use_case_harness.temp_dir_path().join("repos");
        let remote_dir = base_use_case_harness.temp_dir_path().join("remote/foo");

        let catalog = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog())
            .add::<SyncToJobImpl>()
            .add::<SyncServiceImpl>()
            .add::<SyncRequestBuilder>()
            .add::<SimpleTransferProtocol>()
            .add::<DummySmartTransferProtocolClient>()
            .add::<IpfsServiceImpl>()
            .add_value(IpfsClient::default())
            .add_value(odf::dataset::IpfsGateway::default())
            .add::<odf::dataset::DatasetFactoryImpl>()
            .add::<odf::dataset::DummyOdfServerAccessTokenResolver>()
            .add::<RemoteDatasetUrlResolverImpl>()
            .add::<RemoteRepositoryRegistryImpl>()
            .add_value(RemoteReposDir::new(repos_dir))
            .build();
        let foo = base_use_case_harness
            .create_root_dataset(&BaseRepoHarness::alias("foo"))
            .await;

        Self {
            base_use_case_harness,
            catalog,
            remote_url: Url::from_directory_path(remote_dir).unwrap(),
            foo,
        }
    }

    fn plan(
        source_head: &odf::Multihash,
        expected_remote_head: Option<&odf::Multihash>,
    ) -> SyncToPlanPayload {
        SyncToPlanPayload {
            source_head: source_head.clone(),
            expected_remote_head: expected_remote_head.cloned(),
        }
    }

    async fn push(
        &self,
        maybe_stored_plan: Option<SyncToPlanPayload>,
        options: SyncOptions,
        hooks: &RecordingHooks<SyncToPlanPayload>,
    ) -> Result<SyncResult, SyncToJobError> {
        self.push_with_access(
            maybe_stored_plan,
            options,
            &odf::dataset::RemoteAccess::node(),
            hooks,
        )
        .await
    }

    async fn push_with_access(
        &self,
        maybe_stored_plan: Option<SyncToPlanPayload>,
        options: SyncOptions,
        dst_access: &odf::dataset::RemoteAccess,
        hooks: &RecordingHooks<SyncToPlanPayload>,
    ) -> Result<SyncResult, SyncToJobError> {
        let attempt = SyncToJobAttempt {
            operation_id: "attempt".to_string(),
            maybe_stored_plan,
            hooks,
        };
        self.catalog
            .get_one::<dyn SyncToJob>()
            .unwrap()
            .run(
                &self.foo.dataset_handle,
                (&self.remote_url).into(),
                dst_access,
                options,
                None,
                attempt,
            )
            .await
    }

    /// Runs the job with a stored plan and asserts that it planned nothing
    async fn push_following(
        &self,
        stored_plan: SyncToPlanPayload,
    ) -> Result<SyncResult, SyncToJobError> {
        let hooks = RecordingHooks::default();
        let result = self
            .push(Some(stored_plan), SyncOptions::default(), &hooks)
            .await;
        assert_eq!(hooks.planned(), vec![]);
        result
    }

    /// Pushes `foo` past the job, whatever the principal may do
    async fn push_by_earlier_attempt(&self) {
        let request = self
            .catalog
            .get_one::<SyncRequestBuilder>()
            .unwrap()
            .build_sync_request(
                self.foo.dataset_handle.as_local_ref(),
                (&self.remote_url).into(),
                true,
            )
            .await
            .unwrap();
        self.catalog
            .get_one::<dyn SyncService>()
            .unwrap()
            .sync_to(request, SyncOptions::default(), None)
            .await
            .unwrap();
    }

    /// Creates the dataset at the remote with the `Seed` of `foo` only; returns
    /// its hash
    async fn create_remote_from_seed(&self) -> odf::Multihash {
        let seed = self
            .foo
            .dataset
            .as_metadata_chain()
            .get_block(&self.foo.head)
            .await
            .unwrap()
            .prev_block_hash
            .unwrap();
        let mut request = self
            .catalog
            .get_one::<SyncRequestBuilder>()
            .unwrap()
            .build_sync_request(
                self.foo.dataset_handle.as_local_ref(),
                (&self.remote_url).into(),
                true,
            )
            .await
            .unwrap();
        request.src_head = seed.clone();
        self.catalog
            .get_one::<dyn SyncService>()
            .unwrap()
            .sync_to(request, SyncOptions::default(), None)
            .await
            .unwrap();
        seed
    }

    async fn remote_head(&self) -> Option<odf::Multihash> {
        let dataset = self
            .catalog
            .get_one::<dyn odf::dataset::DatasetFactory>()
            .unwrap()
            .get_dataset(&self.remote_url, false)
            .await
            .unwrap();
        try_resolve_head(dataset.as_metadata_chain()).await.unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
