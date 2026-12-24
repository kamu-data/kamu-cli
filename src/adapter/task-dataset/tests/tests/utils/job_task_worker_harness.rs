// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::fs::create_dir;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use background_agent_host::CancellationToken;
use dill::CatalogBuilder;
use kamu::*;
use kamu_accounts::DEFAULT_ACCOUNT_NAME_STR;
use kamu_adapter_task_dataset::{
    HeadMoved,
    SyncAddressConfig,
    SyncFromTaskKind,
    SyncToTaskKind,
    register_worker_dependencies,
};
use kamu_core::*;
use kamu_datasets::{DatasetRegistry, DatasetRegistryExt};
use kamu_datasets_services::testing::{DatasetReferenceRace, RacingDatasetLfsBuilder};
use kamu_resources::{DeclarativeResourceState, ResourceID};
use kamu_task_system::{ExecutionDenied, TaskPayload, TaskWorkersConfig, TypedTaskKind};
use kamu_task_system_services::testing::{
    BaseTaskServiceHarness,
    BaseTaskServiceHarnessOpts,
    ScriptedTaskQueueRepository,
    TaskQueueScript,
};
use kamu_task_system_services::{TaskExecution, TaskExecutionEnd, TaskWorker};
use odf::metadata::testing::MetadataFactory;
use serde::de::DeserializeOwned;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Tasks that run the job of an operation on real datasets, all owned by
/// [`Self::OWNER`]
#[oop::extend(BaseTaskServiceHarness, base)]
pub struct JobTaskWorkerHarness {
    base: BaseTaskServiceHarness,
}

impl JobTaskWorkerHarness {
    pub const OWNER: &str = "alice";

    /// The datasets named belong to [`Self::OWNER`] and hold no blocks before
    /// [`Self::create_dataset`]. `register_job` registers the job the workers run
    pub async fn new(datasets: &[&str], register_job: fn(&mut CatalogBuilder)) -> Self {
        Self::with_config(datasets, register_job, TaskWorkersConfig::default()).await
    }

    pub async fn with_config(
        datasets: &[&str],
        register_job: fn(&mut CatalogBuilder),
        workers_config: TaskWorkersConfig,
    ) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            register_task_queue: |b| {
                b.add_value(TaskQueueScript::default());
                b.add::<ScriptedTaskQueueRepository>();
            },
            register_workers: Some(|b| {
                register_worker_dependencies(b);
                b.add_value(SyncAddressConfig::default());
            }),
            register_additional_dependencies: Some(register_job),
            workers_config,
            transactional: true,
            fake_time: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        // The single-tenant registry gives every dataset to the default account
        base.ensure_test_account(DEFAULT_ACCOUNT_NAME_STR).await;
        for name in datasets {
            base.add_dataset(Self::OWNER, name).await;
        }
        Self { base }
    }

    /// A `SyncFrom` spec of `target` from `url`, with credentials when given
    pub fn sync_from_spec(
        target: impl Into<serde_json::Value>,
        url: &str,
        maybe_auth: Option<serde_json::Value>,
    ) -> serde_json::Value {
        Self::sync_spec(
            SyncFromTaskKind::KIND,
            "source",
            &target.into(),
            url,
            maybe_auth,
        )
    }

    /// A `SyncTo` spec of `target` to `url`, with credentials when given
    pub fn sync_to_spec(
        target: impl Into<serde_json::Value>,
        url: &str,
        maybe_auth: Option<serde_json::Value>,
    ) -> serde_json::Value {
        Self::sync_spec(
            SyncToTaskKind::KIND,
            "destination",
            &target.into(),
            url,
            maybe_auth,
        )
    }

    fn sync_spec(
        kind: &str,
        endpoint_field: &str,
        target: &serde_json::Value,
        url: &str,
        maybe_auth: Option<serde_json::Value>,
    ) -> serde_json::Value {
        let mut endpoint = serde_json::json!({"url": url});
        if let Some(auth) = maybe_auth {
            endpoint["auth"] = auth;
        }
        let mut spec = serde_json::json!({"kind": kind, "target": target});
        spec[endpoint_field] = endpoint;
        spec
    }

    pub fn register_datasets(b: &mut CatalogBuilder) {
        let temp_dir = tempfile::tempdir().unwrap();
        let datasets_dir = temp_dir.path().join("datasets");
        let run_info_dir = temp_dir.path().join("run");
        create_dir(&datasets_dir).unwrap();
        create_dir(&run_info_dir).unwrap();
        let cache_dir = temp_dir.path().join("cache");
        create_dir(&cache_dir).unwrap();

        b.add_value(temp_dir)
            .add_value(RunInfoDir::new(run_info_dir))
            .add_value(CacheDir::new(cache_dir))
            .add_value(TenancyConfig::SingleTenant)
            .add_builder(odf::dataset::DatasetStorageUnitLocalFs::builder(
                datasets_dir,
            ))
            .add::<DatasetRegistrySoloUnitBridge>()
            .add_value(DatasetReferenceRace::default())
            .add::<RacingDatasetLfsBuilder>();
    }

    /// The ID `BaseTaskServiceHarness::add_dataset` gives the dataset
    pub fn dataset_id(name: &str) -> odf::DatasetID {
        odf::DatasetID::new_seeded_ed25519(format!("{}/{name}", Self::OWNER).as_bytes())
    }

    /// Handle of a root dataset, as the harness names datasets
    pub fn root_handle(name: &str) -> odf::DatasetHandle {
        odf::DatasetHandle::new_with_seeded_id(
            odf::ResourceOwnerHandle::new_user_seeded(Self::OWNER),
            Self::dataset_id(name),
            odf::DatasetName::new_unchecked(name),
            odf::DatasetKind::Root,
        )
    }

    pub async fn create_dataset(&self, snapshot: odf::DatasetSnapshot) {
        let dataset_id = Self::dataset_id(snapshot.name.dataset_name.as_str());
        odf::dataset::testing::create_test_dataset_from_snapshot(
            self.dataset_registry().as_ref(),
            self.catalog()
                .get_one::<dyn odf::DatasetStorageUnitWriter>()
                .unwrap()
                .as_ref(),
            snapshot,
            dataset_id,
            self.now(),
        )
        .await
        .unwrap();
    }

    /// A root dataset with a schema and no data
    pub async fn create_root(&self, name: &str) {
        self.create_dataset(
            MetadataFactory::dataset_snapshot()
                .name(name)
                .kind(odf::DatasetKind::Root)
                .push_event(MetadataFactory::set_data_schema().build())
                .build(),
        )
        .await;
    }

    fn dataset_registry(&self) -> Arc<dyn DatasetRegistry> {
        self.catalog().get_one().unwrap()
    }

    pub async fn head(&self, name: &str) -> odf::Multihash {
        self.dataset_registry()
            .get_dataset_by_id(&Self::dataset_id(name))
            .await
            .unwrap()
            .as_metadata_chain()
            .resolve_ref(&odf::BlockRef::Head)
            .await
            .unwrap()
    }

    /// Appends a block and moves `HEAD` to it, the way another writer would
    pub async fn append(&self, name: &str, event: impl Into<odf::MetadataEvent>) -> odf::Multihash {
        self.append_with(name, event, odf::dataset::AppendOpts::default())
            .await
    }

    async fn append_with(
        &self,
        name: &str,
        event: impl Into<odf::MetadataEvent>,
        opts: odf::dataset::AppendOpts<'_>,
    ) -> odf::Multihash {
        let dataset = self
            .dataset_registry()
            .get_dataset_by_id(&Self::dataset_id(name))
            .await
            .unwrap();
        let chain = dataset.as_metadata_chain();
        let head = self.head(name).await;
        let head_block = chain.get_block(&head).await.unwrap();
        chain
            .append(
                MetadataFactory::metadata_block(event)
                    .prev(&head, head_block.sequence_number)
                    .system_time(self.now())
                    .build(),
                opts,
            )
            .await
            .unwrap()
    }

    pub async fn append_info(&self, name: &str) -> odf::Multihash {
        self.append(
            name,
            MetadataFactory::set_info()
                .description("concurrent")
                .build(),
        )
        .await
    }

    /// Stores a block after `HEAD` without moving `HEAD` to it, as a transfer
    /// does before its commit
    pub async fn store_info_block(&self, name: &str) -> odf::Multihash {
        self.append_with(
            name,
            MetadataFactory::set_info()
                .description("concurrent")
                .build(),
            odf::dataset::AppendOpts {
                update_ref: None,
                ..odf::dataset::AppendOpts::default()
            },
        )
        .await
    }

    /// Another writer moves `HEAD` of the dataset right before the next commit;
    /// returns the head it moves to
    pub async fn race_next_commit(&self, name: &str) -> odf::Multihash {
        let concurrent_head = self.store_info_block(name).await;
        self.catalog()
            .get_one::<DatasetReferenceRace>()
            .unwrap()
            .move_reference_before_next_update(self.catalog(), concurrent_head.clone());
        concurrent_head
    }

    /// The next commit is not allowed to move `HEAD`
    pub fn deny_next_commit(&self) {
        self.catalog()
            .get_one::<DatasetReferenceRace>()
            .unwrap()
            .deny_next_update();
    }

    /// Applies a task and has it admitted
    pub async fn queue(&self, spec: serde_json::Value) -> ResourceID {
        let task = self.apply_task_as_admin(spec).await;
        self.settle().await;
        *task.id()
    }

    /// [`Self::queue`] for a task of a flow, which runs as [`Self::OWNER`]
    pub async fn queue_as_flow(&self, spec: serde_json::Value) -> ResourceID {
        let task = self.apply_task_as_node(Self::OWNER, spec).await;
        self.settle().await;
        *task.id()
    }

    /// [`Self::queue`] for a task that [`Self::OWNER`] applies
    pub async fn queue_by_owner(&self, spec: serde_json::Value) -> ResourceID {
        let task = self.apply_task(Self::OWNER, None, None, spec).await;
        self.settle().await;
        *task.unwrap().expect_applied().state.id()
    }

    /// Requests the deletion of a running task once `started` completes, and
    /// checks that its worker cancels it
    pub async fn cancel_after(
        &self,
        worker: &impl TaskWorker,
        id: &ResourceID,
        started: impl Future<Output = ()>,
    ) {
        let mut execution = self.claim_task(id).await;
        let (end, ()) = tokio::join!(
            worker.execute(&mut execution, CancellationToken::new()),
            async {
                started.await;
                self.request_deletion(id).await;
                self.advance_until(async || {
                    self.status(id).await == odf::metadata::tasks::TaskStatus::Finished
                })
                .await;
            }
        );
        assert_matches!(end, Ok(TaskExecutionEnd::Finished));
        self.settle().await;
        self.assert_cancelled(id).await;
    }

    /// Requests the deletion of a claimed task before its worker starts, and
    /// checks that the worker cancels it
    pub async fn cancel_before_start(&self, worker: &impl TaskWorker, id: &ResourceID) {
        let mut execution = self.claim_task(id).await;
        self.request_deletion(id).await;
        let end = worker
            .execute(&mut execution, CancellationToken::new())
            .await;
        assert_matches!(end, Ok(TaskExecutionEnd::Finished));
        self.settle().await;
        self.assert_cancelled(id).await;
    }

    async fn advance_until(&self, condition: impl AsyncFn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition().await {
                self.advance_clock(TaskExecution::CANCELLATION_CHECK_INTERVAL);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    /// The task failed as it may not use the dataset, or as there is none
    pub async fn assert_denied(&self, id: &ResourceID, dataset: &str) {
        let failed = self.failure(id).await;
        assert_eq!(
            failed.message,
            "A dataset that the task needs does not exist, or the task may not use it"
        );
        assert!(!failed.recoverable);
        assert_eq!(
            self.failure_payload::<ExecutionDenied>(id).await,
            ExecutionDenied::new(Self::dataset_id(dataset))
        );
    }

    /// The task failed as it found `actual_head` where it expected
    /// `expected_head`, or a head it did not know of
    pub async fn assert_head_moved(
        &self,
        id: &ResourceID,
        recoverable: bool,
        expected_head: Option<odf::Multihash>,
        actual_head: odf::Multihash,
    ) {
        assert_eq!(self.failure(id).await.recoverable, recoverable);
        assert_eq!(
            self.failure_payload::<HeadMoved>(id).await,
            HeadMoved {
                expected_head,
                actual_head: Some(actual_head),
            }
        );
    }

    pub async fn plan<T: DeserializeOwned>(&self, id: &ResourceID) -> Option<T> {
        let plan = self
            .task(id)
            .await
            .status()
            .conditions
            .get::<odf::metadata::tasks::TaskPlan>()?
            .unwrap();
        Some(TaskPayload::from_plan(plan).unwrap())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
