// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::sync::Arc;

use background_agent_host::CancellationToken;
use kamu::testing::DummySmartTransferProtocolClient;
use kamu::utils::ipfs_wrapper::IpfsClient;
use kamu::utils::simple_transfer_protocol::SimpleTransferProtocol;
use kamu::*;
use kamu_accounts_services::utils::AccountAuthorizationHelperImpl;
use kamu_adapter_task_dataset::*;
use kamu_core::*;
use kamu_datasets_services::{DatasetOperationGuardImpl, TransformInputsAccessCheckerImpl};
use kamu_resources::{ResourceConditionsPatch, ResourceID};
use kamu_task_system::{TaskErrorPayload, TaskPayload};
use kamu_task_system_services::{TaskExecutionEnd, TaskWorker};
use odf::metadata::tasks::{TaskOutcome, TaskStatus};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use serde_json::json;
use url::Url;

use crate::tests::utils::JobTaskWorkerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_to_task_records_what_it_pushes() {
    let harness = SyncToTaskWorkerHarness::new().await;
    let head = harness.head("foo").await;

    let id = harness.run_new_task().await;

    let result: SyncResultPayload = harness.result(&id).await;
    assert_eq!(result.old_block_hash, None);
    assert_eq!(result.new_block_hash, head);
    assert_eq!(
        harness.plan::<SyncToPlanPayload>(&id).await,
        Some(SyncToPlanPayload {
            source_head: head.clone(),
            expected_remote_head: None,
        })
    );
    assert_eq!(harness.remote_head().await, Some(head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_to_task_to_a_remote_at_its_head_is_a_no_op() {
    let harness = SyncToTaskWorkerHarness::new().await;
    harness.run_new_task().await;

    let id = harness.run_new_task().await;

    assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An earlier attempt pushed the planned head, and then lost its claim
#[tokio::test]
async fn test_sync_to_task_takes_a_push_of_an_earlier_attempt_for_its_own() {
    let harness = SyncToTaskWorkerHarness::new().await;
    let planned_head = harness.head("foo").await;
    let id = harness.queue_task().await;
    harness.store_plan(&id, &planned_head).await;
    harness.push_by_earlier_attempt().await;
    harness.append_info("foo").await;

    harness.run(&id).await;

    assert_eq!(harness.pushed_head(&id).await, planned_head);
    assert_eq!(harness.remote_head().await, Some(planned_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_to_task_pushes_the_planned_head_of_an_earlier_attempt() {
    let harness = SyncToTaskWorkerHarness::new().await;
    let planned_head = harness.head("foo").await;
    let id = harness.queue_task().await;
    harness.store_plan(&id, &planned_head).await;
    harness.append_info("foo").await;

    harness.run(&id).await;

    assert_eq!(harness.pushed_head(&id).await, planned_head);
    assert_eq!(harness.remote_head().await, Some(planned_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_to_task_leaves_a_remote_that_moved_since_its_plan() {
    let harness = SyncToTaskWorkerHarness::new().await;
    let remote_head = harness.head("foo").await;
    harness.run_new_task().await;
    let planned_head = harness.append_info("foo").await;
    let id = harness.queue_task().await;
    harness.store_plan(&id, &planned_head).await;

    harness.run(&id).await;

    let failed = harness.failure(&id).await;
    assert_eq!(
        failed.message,
        "The remote dataset was changed by another writer during the push"
    );
    assert!(failed.recoverable);
    assert_eq!(
        HeadMoved::from_task_error(&failed.error.unwrap())
            .unwrap()
            .unwrap(),
        HeadMoved {
            expected_head: None,
            actual_head: Some(remote_head.clone()),
        }
    );
    assert_eq!(harness.remote_head().await, Some(remote_head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The node creates a push for a flow, which anyone who maintains the dataset
/// may start: it gets no more than what it names, although its owner is an
/// administrator
#[tokio::test]
async fn test_sync_to_task_of_a_flow_may_not_use_what_the_node_has_access_to() {
    let harness = SyncToTaskWorkerHarness::new().await;
    harness.make_admin(JobTaskWorkerHarness::OWNER).await;
    let id = harness
        .queue_as_flow(SyncToTaskWorkerHarness::spec(harness.remote_url.as_str()))
        .await;

    harness.run(&id).await;

    let failed = harness.failure(&id).await;
    assert!(
        failed.message.starts_with(
            "The task may not sync: a 'file' URL may reach what only the node may use"
        ),
        "{failed:?}"
    );
    assert_eq!(harness.remote_head().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_to_task_of_a_source_it_may_not_read_is_denied() {
    let harness = SyncToTaskWorkerHarness::new().await;
    let id = harness
        .queue_by_owner(SyncToTaskWorkerHarness::spec(
            "odf+https://remote.example/foo/",
        ))
        .await;
    harness.revoke(
        JobTaskWorkerHarness::OWNER,
        &JobTaskWorkerHarness::dataset_id("foo"),
    );

    harness.run(&id).await;

    harness.assert_denied(&id, "foo").await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_to_task_cancelled_before_its_push_pushes_nothing() {
    let harness = SyncToTaskWorkerHarness::new().await;
    let id = harness.queue_task().await;
    let mut execution = harness.claim_task(&id).await;
    harness.request_deletion(&id).await;

    let end = harness
        .worker()
        .execute(&mut execution, CancellationToken::new())
        .await;

    assert_matches!(end, Ok(TaskExecutionEnd::Finished));
    harness.settle().await;
    harness.assert_cancelled(&id).await;
    assert_eq!(harness.remote_head().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The remote has the push already, which cannot be taken back
#[tokio::test]
async fn test_sync_to_task_cancelled_after_its_push_succeeds() {
    let harness = SyncToTaskWorkerHarness::new().await;
    let head = harness.head("foo").await;
    let id = harness.queue_task().await;
    harness.request_deletion_during_next_finish(id);

    harness.run(&id).await;

    assert_eq!(harness.pushed_head(&id).await, head);
    assert_eq!(harness.status(&id).await, TaskStatus::Finished);
    assert_eq!(harness.remote_head().await, Some(head));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `SyncTo` tasks of root `foo`, owned by `alice`, run by the real job to a
/// remote dataset in a directory
#[oop::extend(JobTaskWorkerHarness, base)]
struct SyncToTaskWorkerHarness {
    base: JobTaskWorkerHarness,
    remote_url: Url,
    _remote_dir: tempfile::TempDir,
}

impl SyncToTaskWorkerHarness {
    /// `foo` has a `Seed` and a schema
    async fn new() -> Self {
        let base = JobTaskWorkerHarness::new(&["foo"], |b| {
            JobTaskWorkerHarness::register_datasets(b);
            let repos_dir = tempfile::tempdir().unwrap();
            b.add::<SyncToJobImpl>()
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
                .add_value(RemoteReposDir::new(repos_dir.path().to_path_buf()))
                .add_value(Arc::new(repos_dir))
                .add::<AccountAuthorizationHelperImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add::<TransformInputsAccessCheckerImpl>();
        })
        .await;
        base.create_dataset(
            MetadataFactory::dataset_snapshot()
                .name("foo")
                .kind(odf::DatasetKind::Root)
                .push_event(MetadataFactory::set_data_schema().build())
                .build(),
        )
        .await;
        let remote_dir = tempfile::tempdir().unwrap();
        Self {
            base,
            remote_url: Url::from_directory_path(remote_dir.path().join("foo")).unwrap(),
            _remote_dir: remote_dir,
        }
    }

    fn worker(&self) -> Arc<SyncToTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    fn spec(url: &str) -> serde_json::Value {
        json!({"kind": "SyncTo", "target": "Dataset:alice/foo", "destination": {"url": url}})
    }

    /// A push to the remote directory, applied by an administrator
    async fn queue_task(&self) -> ResourceID {
        self.queue(Self::spec(self.remote_url.as_str())).await
    }

    async fn run(&self, id: &ResourceID) {
        self.run_with(self.worker().as_ref(), id).await;
    }

    async fn run_new_task(&self) -> ResourceID {
        let id = self.queue_task().await;
        self.run(&id).await;
        id
    }

    /// The head that the finished task records as pushed
    async fn pushed_head(&self, id: &ResourceID) -> odf::Multihash {
        self.result::<SyncResultPayload>(id).await.new_block_hash
    }

    /// Saves the plan of an earlier attempt, which found no dataset at the
    /// remote
    async fn store_plan(&self, id: &ResourceID, source_head: &odf::Multihash) {
        let plan = TaskPayload::to_plan(&SyncToPlanPayload {
            source_head: source_head.clone(),
            expected_remote_head: None,
        })
        .unwrap();
        let task = self.task(id).await;
        self.update_conditions(&task, &ResourceConditionsPatch::new().set(plan))
            .await
            .unwrap();
    }

    /// Pushes `foo` past any task
    async fn push_by_earlier_attempt(&self) {
        let request = self
            .catalog()
            .get_one::<SyncRequestBuilder>()
            .unwrap()
            .build_sync_request(
                JobTaskWorkerHarness::dataset_id("foo").as_local_ref(),
                (&self.remote_url).into(),
                true,
            )
            .await
            .unwrap();
        self.catalog()
            .get_one::<dyn SyncService>()
            .unwrap()
            .sync_to(request, SyncOptions::default(), None)
            .await
            .unwrap();
    }

    async fn remote_head(&self) -> Option<odf::Multihash> {
        let dataset = self
            .catalog()
            .get_one::<dyn odf::dataset::DatasetFactory>()
            .unwrap()
            .get_dataset(&self.remote_url, false)
            .await
            .unwrap();
        try_resolve_head(dataset.as_metadata_chain()).await.unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
