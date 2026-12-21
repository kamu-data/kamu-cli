// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::HashSet;
use std::sync::Arc;

use job_hooks::{JobHookError, MAX_INTERRUPTED_TRIES};
use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu::*;
use kamu_core::testing::ReportedHeads;
use kamu_core::*;
use kamu_datasets::{CreateDatasetResult, MockDatasetPermissionChecker};
use pretty_assertions::assert_eq;

use super::recording_hooks::RecordingHooks;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_calls_hooks_and_commits() {
    let harness = PollingIngestJobHarness::updating().await;
    let (old_head, new_head) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::default();
    let result = harness.run(&hooks).await;

    assert_matches!(result, Ok(PollingIngestResult::Updated { .. }));
    assert_eq!(
        hooks.planned(),
        vec![PollingIngestPlanPayload {
            dataset_id: harness.foo.dataset_handle.id.clone(),
            old_block_hash: old_head.clone(),
            prev_offset: None,
            prev_source_state: None,
        }]
    );
    assert_eq!(hooks.committed(), vec![(old_head, new_head.clone())]);
    assert_eq!(harness.get_head(&harness.foo).await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_up_to_date_commits_nothing() {
    let harness = PollingIngestJobHarness::new(
        MockPollingIngestService::new().make_expect_ingest(PollingIngestJobHarness::alias_foo()),
    )
    .await;

    let hooks = RecordingHooks::default();
    let result = harness.run(&hooks).await;

    assert_matches!(result, Ok(PollingIngestResult::UpToDate { .. }));
    assert_eq!(hooks.planned().len(), 1);
    assert_eq!(hooks.committed(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_stopped_when_planned() {
    let harness = PollingIngestJobHarness::new(MockPollingIngestService::new()).await;

    let hooks = RecordingHooks::stopping_when_planned();
    let result = harness.run(&hooks).await;

    assert_matches!(
        result,
        Err(PollingIngestJobError::Hook(JobHookError::Stopped))
    );
    assert_eq!(harness.get_head(&harness.foo).await, harness.foo.head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_stopped_on_commit() {
    let harness = PollingIngestJobHarness::updating().await;
    let (old_head, _) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::stopping_on_commit();
    let result = harness.run(&hooks).await;

    assert_matches!(
        result,
        Err(PollingIngestJobError::Hook(JobHookError::Stopped))
    );
    assert_eq!(harness.get_head(&harness.foo).await, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_redoes_interrupted_commit_without_another_fetch() {
    // The mock service expects a single ingest
    let harness = PollingIngestJobHarness::updating().await;
    let (_, new_head) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::interrupting_commits(2);
    let result = harness.run(&hooks).await;

    assert_matches!(result, Ok(PollingIngestResult::Updated { .. }));
    assert_eq!(hooks.planned().len(), 1);
    assert_eq!(hooks.committed().len(), 3);
    assert_eq!(harness.get_head(&harness.foo).await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_fails_when_every_commit_is_interrupted() {
    let harness = PollingIngestJobHarness::updating().await;
    let (old_head, _) = harness.prepare_new_head().await;

    let hooks = RecordingHooks::interrupting_commits(usize::MAX);
    let result = harness.run(&hooks).await;

    // Not an interruption, after which the caller would run the job again
    assert_matches!(result, Err(PollingIngestJobError::Internal(_)));
    assert_eq!(hooks.committed().len(), MAX_INTERRUPTED_TRIES);
    assert_eq!(harness.get_head(&harness.foo).await, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_access_refused() {
    let harness = PollingIngestJobHarness::denying_access().await;

    let hooks = RecordingHooks::default();
    let result = harness.run(&hooks).await;

    assert_matches!(
        result,
        Err(PollingIngestJobError::Access(_) | PollingIngestJobError::NotFound(_))
    );
    assert_eq!(hooks.planned(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Root `foo` with a polling source, whose ingest is a mock
#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct PollingIngestJobHarness {
    base_use_case_harness: BaseUseCaseHarness,
    job: Arc<dyn PollingIngestJob>,
    reported_heads: ReportedHeads,
    foo: CreateDatasetResult,
}

impl PollingIngestJobHarness {
    const OPERATION_ID: &str = "attempt-1";

    fn alias_foo() -> odf::DatasetAlias {
        BaseRepoHarness::alias("foo")
    }

    /// The ingest reports the heads of [`Self::prepare_new_head`]
    async fn updating() -> Self {
        let reported_heads = ReportedHeads::default();
        let ingest_service = MockPollingIngestService::new()
            .make_expect_ingest_updated(Self::alias_foo(), reported_heads.clone());
        Self {
            reported_heads,
            ..Self::new(ingest_service).await
        }
    }

    async fn denying_access() -> Self {
        Self::build(
            MockPollingIngestService::new(),
            MockDatasetPermissionChecker::denying(),
        )
        .await
    }

    async fn new(ingest_service: MockPollingIngestService) -> Self {
        Self::build(
            ingest_service,
            MockDatasetPermissionChecker::denying_ids(HashSet::new()),
        )
        .await
    }

    async fn build(
        ingest_service: MockPollingIngestService,
        permission_checker: MockDatasetPermissionChecker,
    ) -> Self {
        let base_use_case_harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .with_maybe_permission_checker(Some(permission_checker)),
        );

        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add::<PollingIngestJobImpl>()
            .add::<PollingIngestPlannerImpl>()
            .add::<IngestEnvVarsResolver>()
            .add_value(ingest_service)
            .bind::<dyn PollingIngestService, MockPollingIngestService>();
        let job = b.build().get_one().unwrap();

        let foo = base_use_case_harness
            .create_root_dataset(&Self::alias_foo())
            .await;

        Self {
            base_use_case_harness,
            job,
            reported_heads: ReportedHeads::default(),
            foo,
        }
    }

    /// Appends the block the ingest will report, without moving `HEAD`; returns
    /// the heads before and after the ingest
    async fn prepare_new_head(&self) -> (odf::Multihash, odf::Multihash) {
        let old_head = self.get_head(&self.foo).await;
        let new_head = self.append_unreferenced_block(&self.foo, "ingested").await;
        self.reported_heads.set(&old_head, &new_head);
        (old_head, new_head)
    }

    async fn run(
        &self,
        hooks: &RecordingHooks<PollingIngestPlanPayload>,
    ) -> Result<PollingIngestResult, PollingIngestJobError> {
        let attempt = PollingIngestJobAttempt {
            operation_id: Self::OPERATION_ID.to_string(),
            maybe_stored_plan: None,
            hooks,
        };
        self.job
            .run(
                &self.foo.dataset_handle,
                PollingIngestOptions::default(),
                None,
                None,
                attempt,
            )
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
