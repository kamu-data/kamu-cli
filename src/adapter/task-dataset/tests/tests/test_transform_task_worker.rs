// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::VecDeque;
use std::fs::create_dir;
use std::future::pending;
use std::iter::repeat_with;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use background_agent_host::CancellationToken;
use chrono::{DateTime, Utc};
use dill::CatalogBuilder;
use internal_error::InternalError;
use job_hooks::JobHookError;
use kamu::*;
use kamu_accounts::Principal;
use kamu_adapter_task_dataset::*;
use kamu_core::engine::*;
use kamu_core::*;
use kamu_datasets::{DatasetRegistry, DatasetRegistryExt, ResolvedDatasetsMap};
use kamu_datasets_services::DatasetOperationGuardImpl;
use kamu_datasets_services::testing::{DatasetReferenceRace, RacingDatasetLfsBuilder};
use kamu_resources::{DeclarativeResourceState, ResourceID};
use kamu_task_system::{TaskErrorPayload, TaskPayload};
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use kamu_task_system_services::{TaskExecution, TaskExecutionEnd, TaskExecutionError, TaskWorker};
use odf::metadata::tasks::{TaskOutcome, TaskOutcomeFailed, TaskStatus};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::{assert_eq, assert_ne};
use serde_json::json;
use time_source::{FakeSystemTimeSource, SystemTimeSource};
use tokio::sync::Notify;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Real job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_records_what_it_commits() {
    let harness = TransformTaskWorkerHarness::with_input_data().await;
    let old_head = harness.head("bar").await;

    let id = harness.run_new_task().await;

    let new_head = harness.head("bar").await;
    assert_ne!(new_head, old_head);
    let result = harness.result(&id).await;
    assert_eq!(result.old_block_hash, old_head);
    assert_eq!(result.new_block_hash, new_head);
    assert_eq!(result.num_records, 0);
    assert!(result.new_watermark.is_some());
    assert_eq!(harness.plan(&id).await.unwrap().old_block_hash, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_without_new_data_is_a_no_op() {
    let never_pulled = TransformTaskWorkerHarness::new().await;
    let id = never_pulled.run_new_task().await;
    assert_matches!(never_pulled.outcome(&id).await, TaskOutcome::NoOp(_));
    assert_eq!(never_pulled.plan(&id).await, None);

    let harness = TransformTaskWorkerHarness::with_input_data().await;
    harness.run_new_task().await;
    let head = harness.head("bar").await;

    let id = harness.run_new_task().await;

    assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
    assert_eq!(harness.head("bar").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_retried_after_a_crash_follows_its_saved_plan() {
    let harness = TransformTaskWorkerHarness::with_input_data().await;
    let id = harness.queue_task().await;

    // The execution is cut off while the engine runs
    harness.engine().hang(true);
    let mut crashed = harness.claim_task(&id).await;
    harness.run_until_engine_hangs(&mut crashed).await;
    assert_eq!(harness.engine().running(), 0);
    BaseTaskServiceHarness::abandon_claim(&crashed).await;
    let saved_plan = harness.plan(&id).await.unwrap();

    harness.append_info("foo").await;
    harness.advance_clock();
    harness.engine().hang(false);
    harness.run_task(&id).await;

    assert_eq!(harness.plan(&id).await, Some(saved_plan));
    let result = harness.result(&id).await;
    assert_eq!(result.new_block_hash, harness.head("bar").await);
    // Each attempt works in a place of its own
    let operation_ids = harness.engine().operation_ids();
    assert_eq!(operation_ids.len(), 2);
    assert_ne!(operation_ids[0], operation_ids[1]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_plans_afresh_when_its_dataset_changed() {
    let harness = TransformTaskWorkerHarness::with_input_data().await;
    let id = harness.queue_task().await;

    harness.engine().hang(true);
    let mut crashed = harness.claim_task(&id).await;
    harness.run_until_engine_hangs(&mut crashed).await;
    BaseTaskServiceHarness::abandon_claim(&crashed).await;

    let moved_head = harness.append_info("bar").await;
    harness.engine().hang(false);
    harness.run_task(&id).await;

    assert_eq!(harness.plan(&id).await.unwrap().old_block_hash, moved_head);
    assert_eq!(harness.result(&id).await.old_block_hash, moved_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_fails_when_another_writer_commits_first() {
    let harness = TransformTaskWorkerHarness::with_input_data().await;
    let expected_head = harness.head("bar").await;
    let concurrent_head = harness.race_next_commit_of_bar().await;

    let id = harness.run_new_task().await;

    // The success recorded in the same transaction was rolled back
    let failed = harness.failure(&id).await;
    assert!(failed.recoverable);
    assert_eq!(
        HeadMoved::from_task_error(&failed.error.unwrap())
            .unwrap()
            .unwrap(),
        HeadMoved {
            expected_head: Some(expected_head),
            actual_head: Some(concurrent_head.clone()),
        }
    );
    assert_eq!(harness.head("bar").await, concurrent_head);
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_cancelled_during_the_engine_run() {
    let harness = TransformTaskWorkerHarness::with_input_data().await;
    let head = harness.head("bar").await;
    let id = harness.queue_task().await;
    let mut execution = harness.claim_task(&id).await;

    harness.engine().hang(true);
    let worker = harness.worker();
    let (end, ()) = tokio::join!(
        worker.execute(&mut execution, CancellationToken::new()),
        async {
            harness.engine().wait_running().await;
            harness.request_deletion(&id).await;
            harness
                .advance_until(async || harness.status(&id).await == TaskStatus::Finished)
                .await;
        }
    );
    assert_matches!(end, Ok(TaskExecutionEnd::Finished));
    harness.settle().await;

    harness.assert_cancelled(&id).await;
    assert_eq!(harness.engine().running(), 0);
    assert_eq!(harness.head("bar").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_stops_its_engine_on_a_shutdown() {
    let harness = TransformTaskWorkerHarness::with_input_data().await;
    let id = harness.queue_task().await;
    let mut execution = harness.claim_task(&id).await;

    harness.engine().hang(true);
    let worker = harness.worker();
    let shutdown = CancellationToken::new();
    let (end, ()) = tokio::join!(worker.execute(&mut execution, shutdown.clone()), async {
        harness.engine().wait_running().await;
        shutdown.cancel();
    });

    assert_matches!(end, Ok(TaskExecutionEnd::ShutDown));
    assert_eq!(harness.engine().running(), 0);
    assert_eq!(harness.status(&id).await, TaskStatus::Running);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_that_lost_its_claim_commits_nothing() {
    let harness = TransformTaskWorkerHarness::with_input_data().await;
    let head = harness.head("bar").await;
    let id = harness.queue_task().await;
    let mut stale = harness.claim_task(&id).await;
    BaseTaskServiceHarness::abandon_claim(&stale).await;

    let end = harness
        .worker()
        .execute(&mut stale, CancellationToken::new())
        .await;

    assert_matches!(end, Err(TaskExecutionError::ClaimLost));
    assert_eq!(harness.head("bar").await, head);
    assert_eq!(harness.status(&id).await, TaskStatus::Queued);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Scripted job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_job_interrupted_by_another_writer_runs_again() {
    let harness = TransformTaskWorkerHarness::with_job_ending([
        Err(JobHookError::Interrupted.into()),
        Ok(TransformResult::UpToDate),
    ])
    .await;

    let id = harness.run_new_task().await;

    assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
    let operation_ids = harness.job_script().operation_ids();
    assert_eq!(operation_ids.len(), 2);
    assert_ne!(operation_ids[0], operation_ids[1]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_failures() {
    let input = MockTransformPlanner::diverged_input();
    let hash = || odf::Multihash::from_digest_sha3_256(b"hash");
    let access_message =
        "The dataset or one of its inputs does not exist, or the task may not use it";

    let cases: [(
        &str,
        TransformJobError,
        &str,
        bool,
        Option<serde_json::Value>,
    ); 7] = [
        (
            "not found",
            odf::DatasetNotFoundError::new(input.as_local_ref()).into(),
            access_message,
            false,
            None,
        ),
        (
            "access refused",
            odf::AccessError::Unauthorized("secret reason".into()).into(),
            access_message,
            false,
            None,
        ),
        (
            "input compacted",
            TransformElaborateError::from(InvalidInputIntervalError {
                input_dataset: input.clone(),
                head: hash(),
                tail: hash(),
            })
            .into(),
            "An input dataset was compacted or reset, so the transform cannot continue from the \
             data it processed last",
            false,
            Some(
                json!({"kind": "InputDatasetCompacted", "inputDataset": {"did": input.id.to_string()}}),
            ),
        ),
        (
            "no transform",
            TransformElaborateError::from(TransformNotDefinedError {}).into(),
            "The dataset does not define a transform",
            false,
            None,
        ),
        (
            "invalid query",
            TransformExecuteError::from(EngineError::from(InvalidQueryError::new(
                "no such column, valid ones are secret",
                vec!["/secret/engine.log".into()],
            )))
            .into(),
            "The engine rejected the query",
            false,
            None,
        ),
        (
            "engine process",
            TransformExecuteError::from(EngineError::from(ProcessError::new(
                Some(1),
                vec!["/secret/engine.log".into()],
            )))
            .into(),
            "The engine failed to run the transform",
            true,
            None,
        ),
        (
            "head moved",
            TransformJobError::RefCASFailed(odf::dataset::RefCASError {
                reference: odf::BlockRef::Head,
                expected: Some(hash()),
                actual: None,
            }),
            "The dataset was changed by another writer during the transform",
            true,
            Some(
                json!({"kind": "HeadMoved", "expectedHead": hash().to_string(), "actualHead": null}),
            ),
        ),
    ];

    for (case, error, message, recoverable, expected_error) in cases {
        let harness = TransformTaskWorkerHarness::with_job_ending([Err(error)]).await;

        let id = harness.run_new_task().await;

        let failed = harness.failure(&id).await;
        assert_eq!(failed.message, message, "{case}");
        assert_eq!(failed.recoverable, recoverable, "{case}");
        assert_eq!(
            failed.error.map(|error| json!(error.entries)),
            expected_error,
            "{case}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_job_interrupted_every_time_ends_with_an_error() {
    let harness = TransformTaskWorkerHarness::with_job_ending(
        repeat_with(|| Err(JobHookError::Interrupted.into())).take(10),
    )
    .await;
    let id = harness.queue_task().await;
    let mut execution = harness.claim_task(&id).await;

    let end = harness
        .worker()
        .execute(&mut execution, CancellationToken::new())
        .await;

    assert_matches!(end, Err(TaskExecutionError::Internal(_)));
    assert_eq!(harness.job_script().operation_ids().len(), 10);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_task_leaves_an_internal_error_to_the_agent() {
    let harness =
        TransformTaskWorkerHarness::with_job_ending([Err(InternalError::new("broken").into())])
            .await;
    let id = harness.queue_task().await;
    let mut execution = harness.claim_task(&id).await;

    let end = harness
        .worker()
        .execute(&mut execution, CancellationToken::new())
        .await;

    assert_matches!(end, Err(TaskExecutionError::Internal(_)));
    assert_eq!(harness.status(&id).await, TaskStatus::Running);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `Transform` tasks of derivative `bar`, whose input is root `foo`, both owned
/// by `alice`
#[oop::extend(BaseTaskServiceHarness, base)]
struct TransformTaskWorkerHarness {
    base: BaseTaskServiceHarness,
}

impl TransformTaskWorkerHarness {
    const OWNER: &str = "alice";

    /// `foo` was never pulled
    async fn new() -> Self {
        let harness = Self::build(|b| {
            Self::register_datasets(b);
            b.add::<TransformJobImpl>()
                .add::<TransformPlannerImpl>()
                .add::<TransformExecutorImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add_value(EngineScript::default())
                .add::<ScriptedEngineProvisioner>();
        })
        .await;
        harness
            .create_dataset(
                MetadataFactory::dataset_snapshot()
                    .name("foo")
                    .kind(odf::DatasetKind::Root)
                    .build(),
            )
            .await;
        harness
            .create_dataset(
                MetadataFactory::dataset_snapshot()
                    .name("bar")
                    .kind(odf::DatasetKind::Derivative)
                    .push_event(
                        MetadataFactory::set_transform()
                            .inputs_from_refs([Self::dataset_id("foo").as_local_ref()])
                            .build(),
                    )
                    .push_event(MetadataFactory::set_data_schema().build())
                    .build(),
            )
            .await;
        harness
    }

    /// `foo` has a watermark to transform
    async fn with_input_data() -> Self {
        let harness = Self::new().await;
        harness
            .append("foo", MetadataFactory::set_data_schema().build())
            .await;
        harness
            .append(
                "foo",
                MetadataFactory::add_data()
                    .new_watermark(Some(harness.now()))
                    .build(),
            )
            .await;
        harness
    }

    /// The job is a script that ends each run as given
    async fn with_job_ending(
        ends: impl IntoIterator<Item = Result<TransformResult, TransformJobError>>,
    ) -> Self {
        let harness = Self::build(|b| {
            b.add_value(TransformJobScript::default())
                .add::<ScriptedTransformJob>();
        })
        .await;
        harness.job_script().ends.lock().unwrap().extend(ends);
        harness
    }

    async fn build(register_job: fn(&mut CatalogBuilder)) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            register_workers: Some(register_worker_dependencies),
            register_additional_dependencies: Some(register_job),
            transactional: true,
            fake_time: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        for name in ["foo", "bar"] {
            base.add_dataset(Self::OWNER, name).await;
        }
        Self { base }
    }

    fn register_datasets(b: &mut CatalogBuilder) {
        let temp_dir = tempfile::tempdir().unwrap();
        let datasets_dir = temp_dir.path().join("datasets");
        let run_info_dir = temp_dir.path().join("run");
        create_dir(&datasets_dir).unwrap();
        create_dir(&run_info_dir).unwrap();

        b.add_value(temp_dir)
            .add_value(RunInfoDir::new(run_info_dir))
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
    fn dataset_id(name: &str) -> odf::DatasetID {
        odf::DatasetID::new_seeded_ed25519(format!("{}/{name}", Self::OWNER).as_bytes())
    }

    async fn create_dataset(&self, snapshot: odf::DatasetSnapshot) {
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

    async fn head(&self, name: &str) -> odf::Multihash {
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
    async fn append(&self, name: &str, event: impl Into<odf::MetadataEvent>) -> odf::Multihash {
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

    async fn append_info(&self, name: &str) -> odf::Multihash {
        self.append(
            name,
            MetadataFactory::set_info()
                .description("concurrent")
                .build(),
        )
        .await
    }

    /// Another writer moves `HEAD` of `bar` right before the next commit;
    /// returns the head it moves to
    async fn race_next_commit_of_bar(&self) -> odf::Multihash {
        let concurrent_head = self
            .append_with(
                "bar",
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

    fn worker(&self) -> Arc<TransformTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    fn engine(&self) -> Arc<EngineScript> {
        self.catalog().get_one().unwrap()
    }

    fn job_script(&self) -> Arc<TransformJobScript> {
        self.catalog().get_one().unwrap()
    }

    /// Applies a task for `bar` and has it admitted
    async fn queue_task(&self) -> ResourceID {
        let task = self
            .apply_task_as_admin(json!({"kind": "Transform", "target": "Dataset:alice/bar"}))
            .await;
        self.settle().await;
        *task.id()
    }

    async fn run_task(&self, id: &ResourceID) {
        let mut execution = self.claim_task(id).await;
        let end = self
            .worker()
            .execute(&mut execution, CancellationToken::new())
            .await;
        assert_matches!(end, Ok(TaskExecutionEnd::Finished));
        self.settle().await;
    }

    async fn run_new_task(&self) -> ResourceID {
        let id = self.queue_task().await;
        self.run_task(&id).await;
        id
    }

    /// Cuts the execution off once its engine runs
    async fn run_until_engine_hangs(&self, execution: &mut TaskExecution) {
        let worker = self.worker();
        let engine = self.engine();
        tokio::select! {
            end = worker.execute(execution, CancellationToken::new()) => {
                panic!("The execution ended early: {end:?}")
            }
            () = engine.wait_running() => {}
        }
    }

    fn now(&self) -> DateTime<Utc> {
        self.catalog()
            .get_one::<dyn SystemTimeSource>()
            .unwrap()
            .now()
    }

    fn advance_clock(&self) {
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

    async fn status(&self, id: &ResourceID) -> TaskStatus {
        BaseTaskServiceHarness::lifecycle(&self.task(id).await).status
    }

    async fn outcome(&self, id: &ResourceID) -> TaskOutcome {
        BaseTaskServiceHarness::lifecycle(&self.task(id).await)
            .outcome
            .unwrap()
    }

    async fn result(&self, id: &ResourceID) -> TransformResultPayload {
        let outcome = self.outcome(id).await;
        let TaskOutcome::Success(success) = outcome else {
            panic!("The task did not succeed: {outcome:?}");
        };
        TaskPayload::from_success(success).unwrap()
    }

    async fn failure(&self, id: &ResourceID) -> TaskOutcomeFailed {
        let outcome = self.outcome(id).await;
        let TaskOutcome::Failed(failed) = outcome else {
            panic!("The task did not fail: {outcome:?}");
        };
        failed
    }

    async fn plan(&self, id: &ResourceID) -> Option<TransformPlanPayload> {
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

/// What the engine does: advances the watermark, or hangs until it is stopped
#[derive(Default)]
struct EngineScript {
    hang: Mutex<bool>,
    operation_ids: Mutex<Vec<String>>,
    running: Mutex<usize>,
    started: Notify,
}

impl EngineScript {
    fn hang(&self, hang: bool) {
        *self.hang.lock().unwrap() = hang;
    }

    fn operation_ids(&self) -> Vec<String> {
        self.operation_ids.lock().unwrap().clone()
    }

    fn running(&self) -> usize {
        *self.running.lock().unwrap()
    }

    async fn wait_running(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.started.notified())
            .await
            .expect("The engine did not start");
    }
}

#[dill::component]
#[dill::interface(dyn EngineProvisioner)]
struct ScriptedEngineProvisioner {
    script: Arc<EngineScript>,
}

#[async_trait::async_trait]
impl EngineProvisioner for ScriptedEngineProvisioner {
    async fn provision_engine(
        &self,
        _engine_id: &str,
        _maybe_listener: Option<Arc<dyn EngineProvisioningListener>>,
    ) -> Result<Arc<dyn Engine>, EngineProvisioningError> {
        Ok(Arc::new(ScriptedEngine {
            script: self.script.clone(),
        }))
    }
}

struct ScriptedEngine {
    script: Arc<EngineScript>,
}

#[async_trait::async_trait]
impl Engine for ScriptedEngine {
    async fn execute_raw_query(
        &self,
        _request: RawQueryRequestExt,
    ) -> Result<RawQueryResponseExt, EngineError> {
        unimplemented!()
    }

    async fn execute_transform(
        &self,
        _request: TransformRequestExt,
        operation_id: &str,
        _datasets_map: &ResolvedDatasetsMap,
    ) -> Result<TransformResponseExt, EngineError> {
        self.script
            .operation_ids
            .lock()
            .unwrap()
            .push(operation_id.to_string());
        let _running = RunningEngine::start(&self.script);
        let hang = *self.script.hang.lock().unwrap();
        if hang {
            pending::<()>().await;
        }
        Ok(TransformResponseExt {
            new_offset_interval: None,
            new_watermark: Some(Utc::now()),
            output_schema: None,
            new_checkpoint: None,
            new_data: None,
            run_dir: None,
        })
    }
}

/// Counts an engine run until it ends or is dropped
struct RunningEngine<'a> {
    script: &'a EngineScript,
}

impl<'a> RunningEngine<'a> {
    fn start(script: &'a EngineScript) -> Self {
        *script.running.lock().unwrap() += 1;
        script.started.notify_one();
        Self { script }
    }
}

impl Drop for RunningEngine<'_> {
    fn drop(&mut self) {
        *self.script.running.lock().unwrap() -= 1;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
struct TransformJobScript {
    ends: Mutex<VecDeque<Result<TransformResult, TransformJobError>>>,
    operation_ids: Mutex<Vec<String>>,
}

impl TransformJobScript {
    fn operation_ids(&self) -> Vec<String> {
        self.operation_ids.lock().unwrap().clone()
    }
}

#[dill::component]
#[dill::interface(dyn TransformJob)]
struct ScriptedTransformJob {
    script: Arc<TransformJobScript>,
}

#[async_trait::async_trait]
impl TransformJob for ScriptedTransformJob {
    async fn run(
        &self,
        _target: &odf::DatasetHandle,
        _maybe_listener: Option<Arc<dyn TransformListener>>,
        attempt: TransformJobAttempt<'_>,
    ) -> Result<TransformResult, TransformJobError> {
        self.script
            .operation_ids
            .lock()
            .unwrap()
            .push(attempt.operation_id);
        self.script.ends.lock().unwrap().pop_front().unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
