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

use background_agent_host::CancellationToken;
use internal_error::InternalError;
use kamu_adapter_task_dataset::*;
use kamu_core::engine::*;
use kamu_core::*;
use kamu_resources::ResourceID;
use kamu_task_system::{TaskErrorPayload, TaskExecutionIdentityMode};
use kamu_task_system_services::testing::BaseTaskServiceHarness;
use kamu_task_system_services::{TaskExecutionEnd, TaskExecutionError, TaskWorker};
use odf::metadata::tasks::TaskStatus;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::tests::utils::{DerivativeTaskWorkerHarness, JobTaskWorkerHarness};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Real job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_records_what_it_verified() {
    let harness = VerifyTaskWorkerHarness::with_transformed_data().await;

    for (dataset, replay_transform, replayed_transform) in [
        ("bar", None, false),
        ("bar", Some(false), false),
        ("bar", Some(true), true),
        // A root has no transforms to replay
        ("foo", Some(true), false),
    ] {
        let engine_runs = harness.engine().operation_ids().len();

        let id = harness.run_new_task(dataset, replay_transform).await;

        assert_eq!(
            harness.result::<VerifyResultPayload>(&id).await,
            VerifyResultPayload {
                verified_head: harness.head(dataset).await,
                replayed_transform,
            },
            "{dataset}, {replay_transform:?}"
        );
        assert_eq!(
            harness.engine().operation_ids().len() - engine_runs,
            usize::from(replayed_transform)
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_replays_nothing_when_the_transform_never_ran() {
    let harness = VerifyTaskWorkerHarness::with_input_data().await;

    let id = harness.run_new_task("bar", Some(true)).await;

    let result: VerifyResultPayload = harness.result(&id).await;
    assert!(!result.replayed_transform);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_fails_for_good_when_an_input_lacks_a_consumed_block() {
    let harness = VerifyTaskWorkerHarness::with_input_data().await;
    let foo_id = JobTaskWorkerHarness::dataset_id("foo");
    harness
        .append(
            "bar",
            MetadataFactory::execute_transform()
                .push_query_input(odf::metadata::ExecuteTransformInput {
                    dataset_id: foo_id.clone(),
                    prev_block_hash: None,
                    new_block_hash: Some(odf::Multihash::from_digest_sha3_256(b"compacted")),
                    prev_offset: None,
                    new_offset: None,
                })
                .new_watermark(Some(harness.now()))
                .build(),
        )
        .await;

    let id = harness.run_new_task("bar", Some(true)).await;

    let failed = harness.failure(&id).await;
    assert!(!failed.recoverable);
    assert_eq!(
        InputDatasetCompacted::from_task_error(&failed.error.unwrap())
            .unwrap()
            .unwrap(),
        InputDatasetCompacted::new(foo_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_fails_for_good_when_a_data_file_is_missing() {
    let harness = VerifyTaskWorkerHarness::with_transformed_data().await;
    let block = harness
        .append(
            "foo",
            MetadataFactory::add_data()
                .some_new_data()
                .new_watermark(Some(harness.now()))
                .build(),
        )
        .await;

    let id = harness.run_new_task("foo", None).await;

    harness
        .assert_verification_failed(&id, VerificationProblem::DataDoesNotMatchMetadata, &block)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_fails_for_good_when_a_transform_is_not_reproducible() {
    let harness = VerifyTaskWorkerHarness::with_transformed_data().await;
    harness.engine().stop_reproducing();

    let id = harness.run_new_task("bar", Some(true)).await;

    let block = harness.head("bar").await;
    harness
        .assert_verification_failed(&id, VerificationProblem::TransformNotReproducible, &block)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_needs_to_read_the_inputs_only_for_a_replay() {
    let harness = VerifyTaskWorkerHarness::with_transformed_data().await;
    let integrity = harness.queue_by_owner(harness.task_spec("bar", None)).await;
    let replay = harness
        .queue_by_owner(harness.task_spec("bar", Some(true)))
        .await;
    let engine_runs = harness.engine().operation_ids().len();
    harness.revoke_owner_of("foo");

    harness.run_task(&integrity).await;
    harness.run_task(&replay).await;

    let result: VerifyResultPayload = harness.result(&integrity).await;
    assert_eq!(result.verified_head, harness.head("bar").await);
    harness.assert_denied(&replay, "foo").await;
    assert_eq!(harness.engine().operation_ids().len(), engine_runs);
    assert_eq!(
        harness.denials_total(VerifyTaskWorker::KIND, TaskExecutionIdentityMode::Enforce),
        1
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_and_a_writer_do_not_wait_for_each_other() {
    let harness = VerifyTaskWorkerHarness::with_transformed_data().await;
    let head_at_start = harness.head("bar").await;
    let id = harness.queue_task("bar", Some(true)).await;
    let mut execution = harness.claim_task(&id).await;
    harness.engine().hang(true);

    let worker = harness.worker();
    let (end, new_head) = tokio::join!(
        worker.execute(&mut execution, CancellationToken::new()),
        async {
            harness.engine().wait_running().await;
            let new_head = harness.append_info("bar").await;
            harness.engine().release();
            new_head
        }
    );

    assert_matches!(end, Ok(TaskExecutionEnd::Finished));
    harness.settle().await;
    let result: VerifyResultPayload = harness.result(&id).await;
    assert_eq!(result.verified_head, head_at_start);
    assert_eq!(harness.head("bar").await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_stops_its_engine_when_cancelled_or_shut_down() {
    let harness = VerifyTaskWorkerHarness::with_transformed_data().await;
    let worker = harness.worker();
    let engine = harness.engine();
    engine.hang(true);

    let id = harness.queue_task("bar", Some(true)).await;
    harness
        .cancel_after(worker.as_ref(), &id, engine.wait_running())
        .await;
    assert_eq!(engine.running(), 0);

    let id = harness.queue_task("bar", Some(true)).await;
    harness
        .shut_down_after(worker.as_ref(), &id, engine.wait_running())
        .await;
    assert_eq!(engine.running(), 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_that_lost_its_claim_records_nothing() {
    let harness = VerifyTaskWorkerHarness::with_transformed_data().await;
    let id = harness.queue_task("bar", None).await;
    let mut stale = harness.claim_task(&id).await;
    BaseTaskServiceHarness::abandon_claim(&stale).await;

    let end = harness
        .worker()
        .execute(&mut stale, CancellationToken::new())
        .await;

    assert_matches!(end, Err(TaskExecutionError::ClaimLost));
    assert_eq!(harness.status(&id).await, TaskStatus::Queued);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Scripted job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_verify_task_failures() {
    let input = MockTransformPlanner::diverged_input();
    let hash = || odf::Multihash::from_digest_sha3_256(b"block");
    let access_message = "A dataset that the task needs does not exist, or the task may not use it";
    let denied = |dataset_id: &odf::DatasetID| json!({"kind": "ExecutionDenied", "dataset": {"did": dataset_id.to_string()}});
    let failed = |problem: &str| json!({"kind": "VerificationFailed", "problem": problem, "blockHash": hash().to_string()});
    let log_files = || vec!["/secret/engine.log".into()];

    let cases: [(
        &str,
        VerificationError,
        &str,
        bool,
        Option<serde_json::Value>,
    ); 11] = [
        (
            "not found",
            odf::DatasetNotFoundError::new(input.as_local_ref()).into(),
            access_message,
            false,
            Some(denied(&input.id)),
        ),
        (
            "access refused",
            odf::AccessError::Unauthorized("secret reason".into()).into(),
            access_message,
            false,
            Some(denied(&JobTaskWorkerHarness::dataset_id("bar"))),
        ),
        (
            "block missing",
            odf::storage::BlockNotFoundError { hash: hash() }.into(),
            "A block of the dataset is missing",
            false,
            Some(failed("BlockNotFound")),
        ),
        (
            "block version",
            odf::storage::BlockVersionError {
                hash: hash(),
                source: "version".into(),
            }
            .into(),
            "A block of the dataset has a version that is not supported",
            false,
            Some(failed("BlockVersion")),
        ),
        (
            "block malformed",
            odf::storage::BlockMalformedError {
                hash: hash(),
                source: "malformed".into(),
            }
            .into(),
            "A block of the dataset is malformed",
            false,
            Some(failed("BlockMalformed")),
        ),
        (
            "checkpoint missing",
            CheckpointDoesNotMatchMetadata {
                block_hash: hash(),
                error: CheckpointVerificationError::FileNotFound {
                    physical_hash: odf::Multihash::from_digest_sha3_256(b"checkpoint"),
                },
            }
            .into(),
            "A checkpoint of the dataset is missing or does not match its block",
            false,
            Some(failed("CheckpointDoesNotMatchMetadata")),
        ),
        (
            "input history rewritten",
            VerifyTransformPlanError::from(InvalidInputIntervalError {
                input_dataset: input.clone(),
                head: hash(),
                tail: hash(),
            })
            .into(),
            "The history of an input dataset does not have the blocks that a transform read, so \
             it cannot be replayed",
            false,
            Some(
                json!({"kind": "InputDatasetCompacted", "inputDataset": {"did": input.id.to_string()}}),
            ),
        ),
        (
            "input without data",
            VerifyTransformPlanError::from(InputNotPulledError {
                dataset_handle: input.clone(),
            })
            .into(),
            "An input dataset has no data yet, so the transforms cannot be replayed",
            true,
            None,
        ),
        (
            "undeclared input",
            VerifyTransformPlanError::from(TransformInputsChangedError {
                dataset_handle: input.clone(),
            })
            .into(),
            "A block of the dataset names an input that its transform does not have",
            false,
            None,
        ),
        (
            "invalid query",
            VerifyTransformError::from(VerifyTransformExecuteError::from(EngineError::from(
                InvalidQueryError::new("no such column, valid ones are secret", log_files()),
            )))
            .into(),
            "The engine rejected the query",
            false,
            None,
        ),
        (
            "engine process",
            VerifyTransformError::from(VerifyTransformExecuteError::from(EngineError::from(
                ProcessError::new(Some(1), log_files()),
            )))
            .into(),
            "The engine failed to run the transform",
            true,
            None,
        ),
    ];

    for (case, error, message, recoverable, expected_error) in cases {
        let harness = VerifyTaskWorkerHarness::with_job_ending(error).await;

        let id = harness.run_new_task("bar", Some(true)).await;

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
async fn test_verify_task_leaves_an_internal_error_to_the_agent() {
    let harness =
        VerifyTaskWorkerHarness::with_job_ending(InternalError::new("broken").into()).await;
    let id = harness.queue_task("bar", None).await;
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

/// `Verify` tasks of root `foo` and derivative `bar`
#[oop::extend(DerivativeTaskWorkerHarness, base)]
struct VerifyTaskWorkerHarness {
    base: DerivativeTaskWorkerHarness,
}

impl VerifyTaskWorkerHarness {
    /// The head of `bar` is the block of its only transform
    /// `bar` was never transformed
    async fn with_input_data() -> Self {
        Self {
            base: DerivativeTaskWorkerHarness::with_input_data(TaskExecutionIdentityMode::Enforce)
                .await,
        }
    }

    async fn with_transformed_data() -> Self {
        let Self { base } = Self::with_input_data().await;
        let id = base
            .queue(json!({"kind": "Transform", "target": "Dataset:alice/bar"}))
            .await;
        let transform_worker: Arc<TransformTaskWorker> = base.catalog().get_one().unwrap();
        base.run_with(transform_worker.as_ref(), &id).await;
        let _: TransformResultPayload = base.result(&id).await;
        Self { base }
    }

    /// The job is a script that fails with `error`
    async fn with_job_ending(error: VerificationError) -> Self {
        let base = DerivativeTaskWorkerHarness::without_datasets(|b| {
            b.add_value(VerifyJobScript::default())
                .add::<ScriptedVerifyJob>();
        })
        .await;
        let script: Arc<VerifyJobScript> = base.catalog().get_one().unwrap();
        *script.error.lock().unwrap() = Some(error);
        Self { base }
    }

    fn worker(&self) -> Arc<VerifyTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    fn task_spec(&self, dataset: &str, replay_transform: Option<bool>) -> serde_json::Value {
        let mut spec = json!({"kind": "Verify", "target": format!("Dataset:alice/{dataset}")});
        if let Some(replay_transform) = replay_transform {
            spec["replayTransform"] = json!(replay_transform);
        }
        spec
    }

    async fn queue_task(&self, dataset: &str, replay_transform: Option<bool>) -> ResourceID {
        self.queue(self.task_spec(dataset, replay_transform)).await
    }

    async fn run_task(&self, id: &ResourceID) {
        self.run_with(self.worker().as_ref(), id).await;
    }

    async fn run_new_task(&self, dataset: &str, replay_transform: Option<bool>) -> ResourceID {
        let id = self.queue_task(dataset, replay_transform).await;
        self.run_task(&id).await;
        id
    }

    async fn assert_verification_failed(
        &self,
        id: &ResourceID,
        problem: VerificationProblem,
        block_hash: &odf::Multihash,
    ) {
        let failed = self.failure(id).await;
        assert!(!failed.recoverable);
        assert_eq!(
            VerificationFailed::from_task_error(&failed.error.unwrap())
                .unwrap()
                .unwrap(),
            VerificationFailed {
                problem,
                block_hash: block_hash.clone(),
            }
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
struct VerifyJobScript {
    error: Mutex<Option<VerificationError>>,
}

#[dill::component]
#[dill::interface(dyn VerifyJob)]
struct ScriptedVerifyJob {
    script: Arc<VerifyJobScript>,
}

#[async_trait::async_trait]
impl VerifyJob for ScriptedVerifyJob {
    async fn run(
        &self,
        request: VerificationRequest<odf::DatasetHandle>,
        _maybe_listener: Option<Arc<dyn VerificationListener>>,
    ) -> VerificationResult {
        let error = self.script.error.lock().unwrap().take().unwrap();
        VerificationResult::err(request.target, error)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
