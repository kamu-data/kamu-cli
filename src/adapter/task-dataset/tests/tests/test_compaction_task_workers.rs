// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use background_agent_host::CancellationToken;
use dill::CatalogBuilder;
use internal_error::{InternalError, ResultIntoInternal};
use kamu::*;
use kamu_adapter_task_dataset::*;
use kamu_core::*;
use kamu_datasets::ResolvedDataset;
use kamu_datasets_services::DatasetOperationGuardImpl;
use kamu_resources::ResourceID;
use kamu_task_system::TaskErrorPayload;
use kamu_task_system_services::testing::BaseTaskServiceHarness;
use kamu_task_system_services::{TaskExecutionEnd, TaskExecutionError, TaskWorker};
use odf::metadata::tasks::{TaskOutcome, TaskStatus};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::{assert_eq, assert_ne};
use serde_json::json;
use tokio::sync::Notify;

use crate::tests::utils::JobTaskWorkerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Real job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_task_records_what_it_commits() {
    let harness = CompactionTaskWorkersHarness::with_data().await;
    let old_head = harness.head("foo").await;

    let id = harness.run_new_compaction(json!({})).await;

    let new_head = harness.head("foo").await;
    assert_ne!(new_head, old_head);
    let result: CompactionResultPayload = harness.result(&id).await;
    assert_eq!(
        result.chain,
        harness.expected_chain(&old_head, &new_head, 3)
    );
    assert_eq!(
        harness.plan(&id).await,
        Some(harness.expected_plan(&old_head, 3))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_to_metadata_task_records_what_it_commits() {
    let harness = CompactionTaskWorkersHarness::with_data().await;
    let old_head = harness.head("foo").await;

    let id = harness.run_new_reset_to_metadata().await;

    let new_head = harness.head("foo").await;
    assert_ne!(new_head, old_head);
    let result: ResetToMetadataResultPayload = harness.result(&id).await;
    assert_eq!(
        result.chain,
        harness.expected_chain(&old_head, &new_head, 2)
    );
    assert_eq!(
        harness.plan(&id).await,
        Some(harness.expected_plan(&old_head, 2))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_tasks_with_nothing_to_do_are_no_ops() {
    let harness = CompactionTaskWorkersHarness::without_data().await;
    let head = harness.head("foo").await;

    for id in [
        harness.run_new_compaction(json!({})).await,
        harness.run_new_reset_to_metadata().await,
    ] {
        assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
    }
    assert_eq!(harness.head("foo").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_tasks_retried_after_a_crash_plan_again() {
    for kind in TestedKind::ALL {
        for head_moves in [false, true] {
            let case = format!("{kind:?}, head moves: {head_moves}");
            let (harness, id, head) = CompactionTaskWorkersHarness::with_hanging_merge(kind).await;

            harness.crash_during_merge(kind, &id).await;
            let old_head = if head_moves {
                harness.append_info("foo").await
            } else {
                head
            };
            harness.executor().hang(false);
            harness.run(kind, &id).await;

            let plan = harness.plan(&id).await.unwrap();
            assert_eq!(plan.old_block_hash, old_head, "{case}");
            let chain = harness.resulting_chain(kind, &id).await;
            assert_eq!(chain.old_block_hash, old_head, "{case}");
            assert_eq!(chain.new_block_hash, harness.head("foo").await, "{case}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_tasks_fail_when_another_writer_commits_first() {
    for kind in TestedKind::ALL {
        let harness = CompactionTaskWorkersHarness::with_data().await;
        let expected_head = harness.head("foo").await;
        let concurrent_head = harness.race_next_commit("foo").await;

        let id = harness.queue_kind(kind).await;
        harness.run(kind, &id).await;

        // The success recorded in the same transaction was rolled back
        let failed = harness.failure(&id).await;
        assert!(failed.recoverable, "{kind:?}");
        assert_eq!(
            HeadMoved::from_task_error(&failed.error.unwrap())
                .unwrap()
                .unwrap(),
            HeadMoved {
                expected_head: Some(expected_head),
                actual_head: Some(concurrent_head.clone()),
            },
            "{kind:?}"
        );
        assert_eq!(harness.head("foo").await, concurrent_head, "{kind:?}");
        assert!(harness.queue_is_empty().await, "{kind:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_task_cancelled_during_the_merge() {
    let (harness, id, head) =
        CompactionTaskWorkersHarness::with_hanging_merge(TestedKind::Compaction).await;

    harness
        .cancel_after(
            harness.compaction_worker().as_ref(),
            &id,
            harness.executor().wait_merging(),
        )
        .await;

    assert_eq!(harness.head("foo").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_task_stops_its_merge_on_a_shutdown() {
    let (harness, id, head) =
        CompactionTaskWorkersHarness::with_hanging_merge(TestedKind::Compaction).await;

    harness
        .shut_down_after(
            harness.compaction_worker().as_ref(),
            &id,
            harness.executor().wait_merging(),
        )
        .await;

    assert_eq!(harness.head("foo").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_tasks_that_lost_their_claim_during_the_merge_commit_nothing() {
    for kind in TestedKind::ALL {
        let (harness, id, head) = CompactionTaskWorkersHarness::with_hanging_merge(kind).await;

        let end = harness.lose_claim_during_merge(kind, &id).await;

        assert_matches!(end, Err(TaskExecutionError::ClaimLost), "{kind:?}");
        assert_eq!(harness.head("foo").await, head, "{kind:?}");
        assert_eq!(harness.status(&id).await, TaskStatus::Queued, "{kind:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Scripted job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_tasks_run_the_job_with_their_options() {
    let harness =
        CompactionTaskWorkersHarness::with_job_ending(|| Ok(CompactionResult::NothingToDo)).await;

    harness.run_new_compaction(json!({})).await;
    harness
        .run_new_compaction(json!({"maxSliceSize": "1MiB", "maxSliceRecords": 10}))
        .await;
    harness.run_new_reset_to_metadata().await;

    let options = |max_slice_size, max_slice_records, keep_metadata_only| CompactionOptions {
        max_slice_size,
        max_slice_records,
        keep_metadata_only,
    };
    assert_eq!(
        harness.job_script().options(),
        vec![
            options(None, None, false),
            options(Some(1024 * 1024), Some(10), false),
            options(None, None, true),
        ]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_task_failures() {
    type MakeError = fn() -> CompactionError;

    // No message stands for a denial
    let cases: [(&str, MakeError, Option<&str>); 4] = [
        (
            "not found",
            || {
                odf::DatasetNotFoundError::new(CompactionTaskWorkersHarness::foo().as_local_ref())
                    .into()
            },
            None,
        ),
        (
            "access refused",
            || odf::AccessError::Unauthorized("secret reason".into()).into(),
            None,
        ),
        (
            "access refused when planning",
            || {
                CompactionPlanningError::from(odf::AccessError::Unauthorized(
                    "secret reason".into(),
                ))
                .into()
            },
            None,
        ),
        (
            "not a root dataset",
            || {
                CompactionPlanningError::from(InvalidDatasetKindError {
                    dataset_alias: CompactionTaskWorkersHarness::foo().alias,
                })
                .into()
            },
            Some("Only a root dataset can be compacted"),
        ),
    ];

    for (case, make_error, message) in cases {
        let harness =
            CompactionTaskWorkersHarness::with_job_ending(move || Err(make_error())).await;

        let id = harness.run_new_compaction(json!({})).await;

        let Some(message) = message else {
            harness.assert_denied(&id, "foo").await;
            continue;
        };
        let failed = harness.failure(&id).await;
        assert_eq!(failed.message, message, "{case}");
        assert!(!failed.recoverable, "{case}");
        assert_eq!(failed.error, None, "{case}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_compaction_task_leaves_a_failed_merge_to_the_agent() {
    let harness = CompactionTaskWorkersHarness::with_job_ending(|| {
        Err(CompactionExecutionError::from(InternalError::new("broken")).into())
    })
    .await;
    let id = harness.queue_compaction(json!({})).await;
    let mut execution = harness.claim_task(&id).await;

    let end = harness
        .compaction_worker()
        .execute(&mut execution, CancellationToken::new())
        .await;

    assert_matches!(end, Err(TaskExecutionError::Internal(_)));
    assert_eq!(harness.status(&id).await, TaskStatus::Running);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `Compaction` and `ResetToMetadata` tasks of root `foo`, owned by `alice`
#[oop::extend(JobTaskWorkerHarness, base)]
struct CompactionTaskWorkersHarness {
    base: JobTaskWorkerHarness,
}

impl CompactionTaskWorkersHarness {
    async fn without_data() -> Self {
        let harness = Self::build(|b| {
            JobTaskWorkerHarness::register_datasets(b);
            b.add::<CompactionJobImpl>()
                .add::<CompactionPlannerImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add_value(CompactionExecutorScript::default())
                .add::<ScriptedCompactionExecutor>();
        })
        .await;
        harness
            .create_dataset(
                MetadataFactory::dataset_snapshot()
                    .name("foo")
                    .kind(odf::DatasetKind::Root)
                    .push_event(MetadataFactory::set_data_schema().build())
                    .build(),
            )
            .await;
        harness
    }

    /// `foo` has two data slices to merge, or to drop
    async fn with_data() -> Self {
        let harness = Self::without_data().await;
        for prev_offset in [None, Some(9)] {
            harness
                .append(
                    "foo",
                    MetadataFactory::add_data()
                        .prev_offset(prev_offset)
                        .some_new_data()
                        .build(),
                )
                .await;
        }
        harness
    }

    /// A queued task of `foo` [with data](Self::with_data), whose merge hangs,
    /// and the head of `foo`
    async fn with_hanging_merge(kind: TestedKind) -> (Self, ResourceID, odf::Multihash) {
        let harness = Self::with_data().await;
        harness.executor().hang(true);
        let id = harness.queue_kind(kind).await;
        let head = harness.head("foo").await;
        (harness, id, head)
    }

    /// The job is a script that ends every run as given
    async fn with_job_ending(
        end: impl Fn() -> Result<CompactionResult, CompactionError> + Send + Sync + 'static,
    ) -> Self {
        let harness = Self::build(|b| {
            b.add_value(CompactionJobScript::default())
                .add::<ScriptedCompactionJob>();
        })
        .await;
        *harness.job_script().end.lock().unwrap() = Some(Box::new(end));
        harness
    }

    async fn build(register_job: fn(&mut CatalogBuilder)) -> Self {
        Self {
            base: JobTaskWorkerHarness::new(&["foo"], register_job).await,
        }
    }

    fn foo() -> odf::DatasetHandle {
        odf::DatasetHandle::new(
            JobTaskWorkerHarness::dataset_id("foo"),
            odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("foo")),
            odf::DatasetKind::Root,
        )
    }

    fn compaction_worker(&self) -> Arc<CompactionTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    fn reset_to_metadata_worker(&self) -> Arc<ResetToMetadataTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    fn executor(&self) -> Arc<CompactionExecutorScript> {
        self.catalog().get_one().unwrap()
    }

    fn job_script(&self) -> Arc<CompactionJobScript> {
        self.catalog().get_one().unwrap()
    }

    /// `limits` are the fields of the spec besides its kind and target
    async fn queue_compaction(&self, mut limits: serde_json::Value) -> ResourceID {
        limits["kind"] = json!("Compaction");
        limits["target"] = json!("Dataset:alice/foo");
        self.queue(limits).await
    }

    async fn queue_reset_to_metadata(&self) -> ResourceID {
        self.queue(json!({
            "kind": "https://kamu.dev/schemas/tasks/v1alpha1/ResetToMetadata",
            "target": "Dataset:alice/foo",
        }))
        .await
    }

    async fn run_new_compaction(&self, limits: serde_json::Value) -> ResourceID {
        let id = self.queue_compaction(limits).await;
        self.run(TestedKind::Compaction, &id).await;
        id
    }

    async fn run_new_reset_to_metadata(&self) -> ResourceID {
        let id = self.queue_reset_to_metadata().await;
        self.run(TestedKind::ResetToMetadata, &id).await;
        id
    }

    async fn queue_kind(&self, kind: TestedKind) -> ResourceID {
        match kind {
            TestedKind::Compaction => self.queue_compaction(json!({})).await,
            TestedKind::ResetToMetadata => self.queue_reset_to_metadata().await,
        }
    }

    /// Runs the queued task to its end
    async fn run(&self, kind: TestedKind, id: &ResourceID) {
        match kind {
            TestedKind::Compaction => self.run_with(self.compaction_worker().as_ref(), id).await,
            TestedKind::ResetToMetadata => {
                self.run_with(self.reset_to_metadata_worker().as_ref(), id)
                    .await;
            }
        }
    }

    /// The execution is cut off during its merge, and the task queued again
    async fn crash_during_merge(&self, kind: TestedKind, id: &ResourceID) {
        let mut execution = self.claim_task(id).await;
        let executor = self.executor();
        let merging = executor.wait_merging();
        match kind {
            TestedKind::Compaction => {
                self.run_until(self.compaction_worker().as_ref(), &mut execution, merging)
                    .await;
            }
            TestedKind::ResetToMetadata => {
                self.run_until(
                    self.reset_to_metadata_worker().as_ref(),
                    &mut execution,
                    merging,
                )
                .await;
            }
        }
        BaseTaskServiceHarness::abandon_claim(&execution).await;
    }

    /// The merge ends after the claim was taken from its execution
    async fn lose_claim_during_merge(
        &self,
        kind: TestedKind,
        id: &ResourceID,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        let mut stale = self.claim_task(id).await;
        let shutdown = CancellationToken::new();
        let execute = async {
            match kind {
                TestedKind::Compaction => {
                    self.compaction_worker().execute(&mut stale, shutdown).await
                }
                TestedKind::ResetToMetadata => {
                    self.reset_to_metadata_worker()
                        .execute(&mut stale, shutdown)
                        .await
                }
            }
        };
        let (end, ()) = tokio::join!(execute, async {
            self.executor().wait_merging().await;
            self.abandon_claim_of(id).await;
            self.executor().finish_merge();
        });
        end
    }

    async fn resulting_chain(&self, kind: TestedKind, id: &ResourceID) -> RewrittenChain {
        match kind {
            TestedKind::Compaction => self.result::<CompactionResultPayload>(id).await.chain,
            TestedKind::ResetToMetadata => {
                self.result::<ResetToMetadataResultPayload>(id).await.chain
            }
        }
    }

    async fn plan(&self, id: &ResourceID) -> Option<CompactionPlanPayload> {
        self.base.plan(id).await
    }

    /// The plan for `foo` [with data](Self::with_data)
    fn expected_plan(
        &self,
        old_head: &odf::Multihash,
        new_num_blocks: usize,
    ) -> CompactionPlanPayload {
        CompactionPlanPayload {
            dataset_id: JobTaskWorkerHarness::dataset_id("foo"),
            old_block_hash: old_head.clone(),
            old_num_blocks: 4,
            new_num_blocks,
        }
    }

    /// The result for `foo` [with data](Self::with_data)
    fn expected_chain(
        &self,
        old_head: &odf::Multihash,
        new_head: &odf::Multihash,
        new_num_blocks: usize,
    ) -> RewrittenChain {
        RewrittenChain {
            old_block_hash: old_head.clone(),
            new_block_hash: new_head.clone(),
            old_num_blocks: 4,
            new_num_blocks,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The kinds whose workers run the same job
#[derive(Debug, Clone, Copy)]
enum TestedKind {
    Compaction,
    ResetToMetadata,
}

impl TestedKind {
    const ALL: [Self; 2] = [Self::Compaction, Self::ResetToMetadata];
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Whether a merge ends at once, or hangs until it is finished or dropped
#[derive(Default)]
struct CompactionExecutorScript {
    hang: Mutex<bool>,
    merging: Notify,
    finished: Notify,
}

impl CompactionExecutorScript {
    fn hang(&self, hang: bool) {
        *self.hang.lock().unwrap() = hang;
    }

    async fn wait_merging(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.merging.notified())
            .await
            .expect("The merge did not start");
    }

    fn finish_merge(&self) {
        self.finished.notify_one();
    }
}

/// Merges no data: the new chain is one block after the `Seed`
#[dill::component]
#[dill::interface(dyn CompactionExecutor)]
struct ScriptedCompactionExecutor {
    script: Arc<CompactionExecutorScript>,
}

#[async_trait::async_trait]
impl CompactionExecutor for ScriptedCompactionExecutor {
    async fn execute(
        &self,
        target: ResolvedDataset,
        plan: CompactionPlan,
        _maybe_listener: Option<Arc<dyn CompactionListener>>,
    ) -> Result<CompactionResult, CompactionExecutionError> {
        let new_num_blocks = plan.new_num_blocks();
        if new_num_blocks == plan.old_num_blocks {
            return Ok(CompactionResult::NothingToDo);
        }

        self.script.merging.notify_one();
        let hang = *self.script.hang.lock().unwrap();
        if hang {
            self.script.finished.notified().await;
        }

        let committed = target
            .commit_event(
                MetadataFactory::set_info()
                    .description("compacted")
                    .build()
                    .into(),
                odf::dataset::CommitOpts {
                    prev_block_hash: Some(Some(&plan.seed)),
                    update_block_ref: false,
                    ..odf::dataset::CommitOpts::default()
                },
            )
            .await
            .int_err()?;
        Ok(CompactionResult::Success {
            old_head: plan.old_head,
            new_head: committed.new_head,
            old_num_blocks: plan.old_num_blocks,
            new_num_blocks,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type CompactionJobEnd = dyn Fn() -> Result<CompactionResult, CompactionError> + Send + Sync;

#[derive(Default)]
struct CompactionJobScript {
    end: Mutex<Option<Box<CompactionJobEnd>>>,
    options: Mutex<Vec<CompactionOptions>>,
}

impl CompactionJobScript {
    /// Those of every run
    fn options(&self) -> Vec<CompactionOptions> {
        self.options.lock().unwrap().clone()
    }
}

#[dill::component]
#[dill::interface(dyn CompactionJob)]
struct ScriptedCompactionJob {
    script: Arc<CompactionJobScript>,
}

#[async_trait::async_trait]
impl CompactionJob for ScriptedCompactionJob {
    async fn run(
        &self,
        _target: &odf::DatasetHandle,
        options: CompactionOptions,
        _maybe_listener: Option<Arc<dyn CompactionListener>>,
        _attempt: CompactionJobAttempt<'_>,
    ) -> Result<CompactionResult, CompactionError> {
        self.script.options.lock().unwrap().push(options);
        self.script.end.lock().unwrap().as_ref().unwrap()()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
