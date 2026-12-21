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
use kamu::*;
use kamu_adapter_task_dataset::*;
use kamu_datasets_services::{DatasetOperationGuardImpl, TransformInputsAccessCheckerImpl};
use kamu_resources::ResourceID;
use kamu_task_system::TaskErrorPayload;
use kamu_task_system_services::testing::BaseTaskServiceHarness;
use kamu_task_system_services::{TaskExecutionEnd, TaskExecutionError, TaskWorker};
use odf::metadata::tasks::{TaskOutcome, TaskStatus};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::{assert_eq, assert_ne};
use serde_json::json;

use crate::tests::utils::JobTaskWorkerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_records_what_it_commits() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;

    let id = harness
        .run_new_task(json!({"newBlockHash": blocks.previous, "oldBlockHash": blocks.head}))
        .await;

    assert_eq!(
        harness.result::<ResetResultPayload>(&id).await,
        ResetResultPayload {
            old_block_hash: blocks.head,
            new_block_hash: blocks.previous.clone(),
        }
    );
    assert_eq!(harness.head("foo").await, blocks.previous);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_goes_to_the_seed_by_default_and_back() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;

    let id = harness.run_new_task(json!({})).await;

    let seed = harness.head("foo").await;
    let result: ResetResultPayload = harness.result(&id).await;
    assert_eq!(result.new_block_hash, seed);
    assert_ne!(seed, blocks.previous);

    // The block is no longer in the history of `HEAD`, but still stored
    let id = harness
        .run_new_task(json!({"newBlockHash": blocks.head}))
        .await;

    let result: ResetResultPayload = harness.result(&id).await;
    assert_eq!(result.old_block_hash, seed);
    assert_eq!(harness.head("foo").await, blocks.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_to_the_current_head_is_a_no_op() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;

    let id = harness
        .run_new_task(json!({"newBlockHash": blocks.head}))
        .await;

    assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
    assert_eq!(harness.head("foo").await, blocks.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_fails_for_good_when_the_head_is_not_the_expected_one() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;

    let id = harness
        .run_new_task(json!({"oldBlockHash": blocks.previous}))
        .await;

    let failed = harness.failure(&id).await;
    assert!(!failed.recoverable);
    assert_eq!(
        HeadMoved::from_task_error(&failed.error.unwrap())
            .unwrap()
            .unwrap(),
        HeadMoved {
            expected_head: Some(blocks.previous),
            actual_head: Some(blocks.head.clone()),
        }
    );
    assert_eq!(harness.head("foo").await, blocks.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_fails_when_another_writer_commits_first() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;
    let concurrent_head = harness.race_next_commit("foo").await;

    let id = harness.run_new_task(json!({})).await;

    // The success recorded in the same transaction was rolled back
    let failed = harness.failure(&id).await;
    assert!(failed.recoverable);
    assert_eq!(
        HeadMoved::from_task_error(&failed.error.unwrap())
            .unwrap()
            .unwrap(),
        HeadMoved {
            expected_head: Some(blocks.head),
            actual_head: Some(concurrent_head.clone()),
        }
    );
    assert_eq!(harness.head("foo").await, concurrent_head);
    assert!(harness.queue_is_empty().await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_to_an_unknown_block_fails() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;
    let unknown = odf::Multihash::from_digest_sha3_256(b"unknown");

    let id = harness.run_new_task(json!({"newBlockHash": unknown})).await;

    let failed = harness.failure(&id).await;
    assert!(!failed.recoverable);
    assert_eq!(
        ResetHeadNotFound::from_task_error(&failed.error.unwrap())
            .unwrap()
            .unwrap(),
        ResetHeadNotFound {
            new_block_hash: unknown,
        }
    );
    assert_eq!(harness.head("foo").await, blocks.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_does_not_tell_a_missing_dataset_from_a_refused_one() {
    let missing = ResetTaskWorkerHarness::without_blocks().await;
    let (refused, _) = ResetTaskWorkerHarness::with_blocks().await;
    refused.deny_next_commit();

    for (case, harness) in [("missing", missing), ("refused", refused)] {
        let id = harness.run_new_task(json!({})).await;

        let failed = harness.failure(&id).await;
        assert_eq!(
            failed.message, "The dataset does not exist, or the task may not use it",
            "{case}"
        );
        assert!(!failed.recoverable, "{case}");
        assert_eq!(failed.error, None, "{case}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_whose_commit_was_interrupted_runs_again() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;
    let id = harness.queue_task(json!({})).await;
    harness.request_deletion_during_next_finish(id);

    // The second run finds the request that interrupted the first one
    harness.run_with(harness.worker().as_ref(), &id).await;

    harness.assert_cancelled(&id).await;
    assert_eq!(harness.head("foo").await, blocks.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_cancelled_before_its_commit_leaves_the_head() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;
    let id = harness.queue_task(json!({})).await;
    let mut execution = harness.claim_task(&id).await;
    harness.request_deletion(&id).await;

    let end = harness
        .worker()
        .execute(&mut execution, CancellationToken::new())
        .await;

    assert_matches!(end, Ok(TaskExecutionEnd::Finished));
    harness.settle().await;
    harness.assert_cancelled(&id).await;
    assert_eq!(harness.head("foo").await, blocks.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reset_task_that_lost_its_claim_commits_nothing() {
    let (harness, blocks) = ResetTaskWorkerHarness::with_blocks().await;
    let id = harness.queue_task(json!({})).await;
    let mut stale = harness.claim_task(&id).await;
    BaseTaskServiceHarness::abandon_claim(&stale).await;

    let end = harness
        .worker()
        .execute(&mut stale, CancellationToken::new())
        .await;

    assert_matches!(end, Err(TaskExecutionError::ClaimLost));
    assert_eq!(harness.head("foo").await, blocks.head);
    assert_eq!(harness.status(&id).await, TaskStatus::Queued);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `Reset` tasks of root `foo`, owned by `alice`, run by the real job
#[oop::extend(JobTaskWorkerHarness, base)]
struct ResetTaskWorkerHarness {
    base: JobTaskWorkerHarness,
}

/// The last two blocks of `foo`
struct Blocks {
    previous: odf::Multihash,
    head: odf::Multihash,
}

impl ResetTaskWorkerHarness {
    /// `foo` is known to the node, but cannot be opened
    async fn without_blocks() -> Self {
        let base = JobTaskWorkerHarness::new(&["foo"], |b| {
            JobTaskWorkerHarness::register_datasets(b);
            b.add::<ResetJobImpl>()
                .add::<ResetPlannerImpl>()
                .add::<ResetExecutorImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add::<TransformInputsAccessCheckerImpl>();
        })
        .await;
        Self { base }
    }

    /// `foo` has a `Seed` and two more blocks
    async fn with_blocks() -> (Self, Blocks) {
        let harness = Self::without_blocks().await;
        harness
            .create_dataset(
                MetadataFactory::dataset_snapshot()
                    .name("foo")
                    .kind(odf::DatasetKind::Root)
                    .push_event(MetadataFactory::set_data_schema().build())
                    .build(),
            )
            .await;
        let previous = harness.head("foo").await;
        let head = harness.append_info("foo").await;
        (harness, Blocks { previous, head })
    }

    fn worker(&self) -> Arc<ResetTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    /// `heads` are the fields of the spec besides its kind and target
    async fn queue_task(&self, mut heads: serde_json::Value) -> ResourceID {
        heads["kind"] = json!("Reset");
        heads["target"] = json!("Dataset:alice/foo");
        self.queue(heads).await
    }

    async fn run_new_task(&self, heads: serde_json::Value) -> ResourceID {
        let id = self.queue_task(heads).await;
        self.run_with(self.worker().as_ref(), &id).await;
        id
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
