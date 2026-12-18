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
use chrono::{DateTime, Utc};
use dill::CatalogBuilder;
use kamu::*;
use kamu_accounts::Principal;
use kamu_adapter_task_dataset::register_worker_dependencies;
use kamu_core::*;
use kamu_datasets::{DatasetRegistry, DatasetRegistryExt};
use kamu_datasets_services::testing::{DatasetReferenceRace, RacingDatasetLfsBuilder};
use kamu_resources::{DeclarativeResourceState, ResourceID};
use kamu_task_system::TaskPayload;
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use kamu_task_system_services::{TaskExecution, TaskExecutionEnd, TaskWorker};
use odf::metadata::tasks::{TaskOutcome, TaskOutcomeFailed, TaskStatus};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use serde::de::DeserializeOwned;
use time_source::{FakeSystemTimeSource, SystemTimeSource};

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
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            register_workers: Some(register_worker_dependencies),
            register_additional_dependencies: Some(register_job),
            transactional: true,
            fake_time: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        for name in datasets {
            base.add_dataset(Self::OWNER, name).await;
        }
        Self { base }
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
            .add_value(Principal::Node)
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

    /// Another writer moves `HEAD` of the dataset right before the next commit;
    /// returns the head it moves to
    pub async fn race_next_commit(&self, name: &str) -> odf::Multihash {
        let concurrent_head = self
            .append_with(
                name,
                MetadataFactory::set_info()
                    .description("concurrent")
                    .build(),
                odf::dataset::AppendOpts {
                    update_ref: None,
                    ..odf::dataset::AppendOpts::default()
                },
            )
            .await;
        self.catalog()
            .get_one::<DatasetReferenceRace>()
            .unwrap()
            .move_reference_before_next_update(self.catalog(), concurrent_head.clone());
        concurrent_head
    }

    /// Applies a task and has it admitted
    pub async fn queue(&self, spec: serde_json::Value) -> ResourceID {
        let task = self.apply_task_as_admin(spec).await;
        self.settle().await;
        *task.id()
    }

    /// Runs the queued task to its end
    pub async fn run_with(&self, worker: &impl TaskWorker, id: &ResourceID) {
        let mut execution = self.claim_task(id).await;
        let end = worker
            .execute(&mut execution, CancellationToken::new())
            .await;
        assert_matches!(end, Ok(TaskExecutionEnd::Finished));
        self.settle().await;
    }

    /// Cuts the execution off once `started` completes
    pub async fn run_until(
        &self,
        worker: &impl TaskWorker,
        execution: &mut TaskExecution,
        started: impl Future<Output = ()>,
    ) {
        tokio::select! {
            end = worker.execute(execution, CancellationToken::new()) => {
                panic!("The execution ended early: {end:?}")
            }
            () = started => {}
        }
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
                self.advance_until(async || self.status(id).await == TaskStatus::Finished)
                    .await;
            }
        );
        assert_matches!(end, Ok(TaskExecutionEnd::Finished));
        self.settle().await;
        self.assert_cancelled(id).await;
    }

    /// Shuts the worker down once `started` completes, and checks that it keeps
    /// its claim
    pub async fn shut_down_after(
        &self,
        worker: &impl TaskWorker,
        id: &ResourceID,
        started: impl Future<Output = ()>,
    ) {
        let mut execution = self.claim_task(id).await;
        let shutdown = CancellationToken::new();
        let (end, ()) = tokio::join!(worker.execute(&mut execution, shutdown.clone()), async {
            started.await;
            shutdown.cancel();
        });
        assert_matches!(end, Ok(TaskExecutionEnd::ShutDown));
        assert_eq!(self.status(id).await, TaskStatus::Running);
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.catalog()
            .get_one::<dyn SystemTimeSource>()
            .unwrap()
            .now()
    }

    pub fn advance_clock(&self) {
        self.catalog()
            .get_one::<FakeSystemTimeSource>()
            .unwrap()
            .advance(TaskExecution::CANCELLATION_CHECK_INTERVAL);
    }

    async fn advance_until(&self, condition: impl AsyncFn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition().await {
                self.advance_clock();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    pub async fn status(&self, id: &ResourceID) -> TaskStatus {
        BaseTaskServiceHarness::lifecycle(&self.task(id).await).status
    }

    pub async fn outcome(&self, id: &ResourceID) -> TaskOutcome {
        BaseTaskServiceHarness::lifecycle(&self.task(id).await)
            .outcome
            .unwrap()
    }

    pub async fn result<T: DeserializeOwned>(&self, id: &ResourceID) -> T {
        let outcome = self.outcome(id).await;
        let TaskOutcome::Success(success) = outcome else {
            panic!("The task did not succeed: {outcome:?}");
        };
        TaskPayload::from_success(success).unwrap()
    }

    pub async fn failure(&self, id: &ResourceID) -> TaskOutcomeFailed {
        let outcome = self.outcome(id).await;
        let TaskOutcome::Failed(failed) = outcome else {
            panic!("The task did not fail: {outcome:?}");
        };
        failed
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
