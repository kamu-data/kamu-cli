// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::fs::write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use background_agent_host::CancellationToken;
use container_runtime::{ContainerRuntime, ContainerRuntimeConfig};
use dill::CatalogBuilder;
use internal_error::InternalError;
use kamu::*;
use kamu_adapter_task_dataset::*;
use kamu_core::engine::*;
use kamu_core::*;
use kamu_datasets_services::{DatasetKeyValueServiceSysEnv, DatasetOperationGuardImpl};
use kamu_resources::ResourceID;
use kamu_task_system::TaskErrorPayload;
use kamu_task_system_services::testing::BaseTaskServiceHarness;
use kamu_task_system_services::{TaskExecutionError, TaskWorker};
use odf::metadata::tasks::{TaskOutcome, TaskStatus};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::{assert_eq, assert_ne};
use serde_json::json;

use crate::tests::utils::{CsvSource, JobTaskWorkerHarness};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Real job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_records_what_it_commits() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    harness.source.publish("A,1000\nB,2000\n", Some("v1"));
    let old_head = harness.head("foo").await;

    let id = harness.run_new_task(json!({})).await;

    let new_head = harness.head("foo").await;
    assert_ne!(new_head, old_head);
    let result: PollingIngestResultPayload = harness.result(&id).await;
    assert_eq!(result.old_block_hash, old_head);
    assert_eq!(result.new_block_hash, new_head);
    assert_eq!(result.num_records, 2);
    assert!(!result.has_more);
    let plan = harness.plan(&id).await.unwrap();
    assert_eq!(plan.old_block_hash, old_head);
    assert_eq!(plan.prev_offset, None);
    assert_eq!(plan.prev_source_state, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_without_new_data_is_a_no_op() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    harness.source.publish("A,1000\n", Some("v1"));
    harness.run_new_task(json!({})).await;
    let head = harness.head("foo").await;

    let id = harness.run_new_task(json!({})).await;

    assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
    assert_eq!(harness.head("foo").await, head);
    let plan = harness.plan(&id).await.unwrap();
    assert_eq!(plan.old_block_hash, head);
    assert_eq!(plan.prev_offset, Some(0));
    assert_eq!(plan.prev_source_state.unwrap().value, "v1");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_leaves_a_large_source_state_out_of_its_plan() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    let large_etag = "v".repeat(70 * 1024);
    harness.source.publish("A,1000\n", Some(&large_etag));
    harness.run_new_task(json!({})).await;

    let id = harness.run_new_task(json!({})).await;

    // The fetch still knows the state: the source was not downloaded again
    assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
    assert_eq!(harness.source.downloads(), 1);
    let plan = harness.plan(&id).await.unwrap();
    assert_eq!(plan.prev_offset, Some(0));
    assert_eq!(plan.prev_source_state, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_fetches_an_uncacheable_source_on_request() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    harness.source.publish("A,1000\n", None);
    harness.run_new_task(json!({})).await;
    harness.source.publish("B,2000\n", None);

    let skipped = harness.run_new_task(json!({})).await;
    assert_matches!(harness.outcome(&skipped).await, TaskOutcome::NoOp(_));
    assert_eq!(harness.source.downloads(), 1);

    let forced = harness
        .run_new_task(json!({"fetchUncacheable": true}))
        .await;
    let result: PollingIngestResultPayload = harness.result(&forced).await;
    assert_eq!(result.num_records, 1);
    assert_eq!(harness.source.downloads(), 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_is_one_iteration() {
    let files = tempfile::tempdir().unwrap();
    for (name, rows) in [("1.csv", "A,1000\n"), ("2.csv", "B,2000\n")] {
        write(files.path().join(name), format!("city,population\n{rows}")).unwrap();
    }
    let harness = PollingIngestTaskWorkerHarness::polling_files(files.path().join("*.csv")).await;

    for expected_has_more in [true, false] {
        let id = harness.run_new_task(json!({})).await;

        let result: PollingIngestResultPayload = harness.result(&id).await;
        assert_eq!(result.num_records, 1);
        assert_eq!(result.has_more, expected_has_more);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_retried_after_a_crash_plans_again() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    harness.source.publish("A,1000\n", Some("v1"));
    let id = harness.queue_task(json!({})).await;

    // The execution is cut off during the download
    harness.source.hang(true);
    let mut crashed = harness.claim_task(&id).await;
    harness
        .run_until(
            harness.worker().as_ref(),
            &mut crashed,
            harness.source.wait_download_started(),
        )
        .await;
    BaseTaskServiceHarness::abandon_claim(&crashed).await;

    let moved_head = harness.append_info("foo").await;
    harness.source.hang(false);
    harness.run_task(&id).await;

    assert_eq!(harness.plan(&id).await.unwrap().old_block_hash, moved_head);
    let result: PollingIngestResultPayload = harness.result(&id).await;
    assert_eq!(result.old_block_hash, moved_head);
    assert_eq!(result.num_records, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_fails_when_another_writer_commits_first() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    harness.source.publish("A,1000\n", Some("v1"));
    let expected_head = harness.head("foo").await;
    let concurrent_head = harness.race_next_commit("foo").await;

    let id = harness.run_new_task(json!({})).await;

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
    assert_eq!(harness.head("foo").await, concurrent_head);

    // The next task ingests what this one downloaded
    let id = harness.run_new_task(json!({})).await;
    let result: PollingIngestResultPayload = harness.result(&id).await;
    assert_eq!(result.num_records, 1);
    assert_eq!(harness.source.downloads(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_stopped_during_the_download_commits_nothing() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    harness.source.publish("A,1000\n", Some("v1"));
    harness.source.hang(true);
    let head = harness.head("foo").await;

    let cancelled = harness.queue_task(json!({})).await;
    harness
        .cancel_after(
            harness.worker().as_ref(),
            &cancelled,
            harness.source.wait_download_started(),
        )
        .await;
    assert_eq!(harness.head("foo").await, head);

    let shut_down = harness.queue_task(json!({})).await;
    harness
        .shut_down_after(
            harness.worker().as_ref(),
            &shut_down,
            harness.source.wait_download_started(),
        )
        .await;
    assert_eq!(harness.head("foo").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_that_lost_its_claim_fetches_nothing() {
    let harness = PollingIngestTaskWorkerHarness::polling_url().await;
    let head = harness.head("foo").await;
    let id = harness.queue_task(json!({})).await;
    let mut stale = harness.claim_task(&id).await;
    BaseTaskServiceHarness::abandon_claim(&stale).await;

    let end = harness
        .worker()
        .execute(&mut stale, CancellationToken::new())
        .await;

    assert_matches!(end, Err(TaskExecutionError::ClaimLost));
    assert_eq!(harness.source.downloads(), 0);
    assert_eq!(harness.head("foo").await, head);
    assert_eq!(harness.status(&id).await, TaskStatus::Queued);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Scripted job
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_passes_its_options_to_the_job() {
    for (spec, fetch_uncacheable, target_records_per_slice) in [
        (json!({}), false, None),
        (
            json!({"fetchUncacheable": true, "targetRecordsPerSlice": 500}),
            true,
            Some(500),
        ),
    ] {
        let harness =
            PollingIngestTaskWorkerHarness::with_job_ending(Ok(PollingIngestResult::UpToDate {
                uncacheable: false,
            }))
            .await;

        harness.run_new_task(spec).await;

        let options = harness.job_script().options.lock().unwrap().take().unwrap();
        assert_eq!(options.fetch_uncacheable, fetch_uncacheable);
        assert_eq!(options.target_records_per_slice, target_records_per_slice);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_failures() {
    let foo = odf::metadata::testing::handle(&"alice", &"foo", odf::DatasetKind::Root);
    let access_message = "A dataset that the task needs does not exist, or the task may not use it";
    let hash = || odf::Multihash::from_digest_sha3_256(b"hash");
    let url = "http://example.com/?token=secret";

    let cases: [(PollingIngestJobError, &str, bool); 12] = [
        (
            odf::DatasetNotFoundError::new(foo.as_local_ref()).into(),
            access_message,
            false,
        ),
        (
            odf::AccessError::Unauthorized("secret reason".into()).into(),
            access_message,
            false,
        ),
        (
            odf::dataset::RefCASError {
                reference: odf::BlockRef::Head,
                expected: Some(hash()),
                actual: None,
            }
            .into(),
            "The dataset was changed by another writer during the ingest",
            true,
        ),
        (
            PollingIngestPlanError::from(PollingSourceNotDefinedError {
                dataset_handle: foo.clone(),
            })
            .into(),
            "The dataset does not define a polling source",
            false,
        ),
        (
            PollingIngestError::unreachable(url, None).into(),
            "The source could not be reached",
            true,
        ),
        (
            PollingIngestError::not_found(url, None).into(),
            "The source was not found",
            true,
        ),
        (
            PollingIngestError::from(IngestParameterNotFound::new("API_KEY")).into(),
            "Environment variable API_KEY is not set",
            false,
        ),
        (
            PollingIngestError::from(InvalidIngestParameterFormat::new("SIZE", "secret")).into(),
            "The value of environment variable SIZE is invalid",
            false,
        ),
        (
            PollingIngestError::from(TemplateError::ValueNotFound(
                TemplateValueNotFoundError::new("env.API_KEY"),
            ))
            .into(),
            "No value is set for 'env.API_KEY'",
            false,
        ),
        (
            PollingIngestError::from(ProcessError::new(Some(1), vec!["/secret/log".into()])).into(),
            "The container of the source failed",
            true,
        ),
        (
            PollingIngestError::from(ReadError::from(BadInputError::new("secret value"))).into(),
            "The fetched data could not be read",
            false,
        ),
        (
            PollingIngestError::from(EngineError::from(InvalidQueryError::new(
                "no such column secret",
                Vec::new(),
            )))
            .into(),
            "The engine rejected the preprocess query",
            false,
        ),
    ];

    for (error, message, recoverable) in cases {
        let harness = PollingIngestTaskWorkerHarness::with_job_ending(Err(error)).await;

        let id = harness.run_new_task(json!({})).await;

        let failed = harness.failure(&id).await;
        assert_eq!(failed.message, message);
        assert_eq!(failed.recoverable, recoverable, "{message}");
        let task = format!("{:?}", harness.task(&id).await);
        assert!(!task.contains("secret"), "{task}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_polling_ingest_task_leaves_an_internal_error_to_the_agent() {
    let harness = PollingIngestTaskWorkerHarness::with_job_ending(Err(PollingIngestError::from(
        InternalError::new("broken"),
    )
    .into()))
    .await;
    let id = harness.queue_task(json!({})).await;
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

/// `PollingIngest` tasks of root `foo`, owned by `alice`
#[oop::extend(JobTaskWorkerHarness, base)]
struct PollingIngestTaskWorkerHarness {
    base: JobTaskWorkerHarness,
    source: CsvSource,
}

impl PollingIngestTaskWorkerHarness {
    /// `foo` polls the harness's source
    async fn polling_url() -> Self {
        Self::polling(|source| {
            odf::metadata::FetchStepUrl {
                url: source.url().to_string(),
                event_time: None,
                cache: None,
                headers: None,
            }
            .into()
        })
        .await
    }

    /// `foo` polls local files, one per iteration
    async fn polling_files(pattern: PathBuf) -> Self {
        Self::polling(|_| {
            odf::metadata::FetchStepFilesGlob {
                path: pattern.display().to_string(),
                event_time: None,
                cache: None,
                order: None,
            }
            .into()
        })
        .await
    }

    async fn polling(fetch: impl FnOnce(&CsvSource) -> odf::metadata::FetchStep) -> Self {
        let harness = Self::build(|b| {
            JobTaskWorkerHarness::register_datasets(b);
            b.add::<PollingIngestJobImpl>()
                .add::<PollingIngestPlannerImpl>()
                .add::<PollingIngestServiceImpl>()
                .add::<IngestEnvVarsResolver>()
                .add::<DatasetOperationGuardImpl>()
                .add::<DatasetKeyValueServiceSysEnv>()
                .add::<FetchService>()
                .add_value(ContainerRuntimeConfig::default())
                .add::<ContainerRuntime>()
                .add::<ObjectStoreRegistryImpl>()
                .add::<ObjectStoreBuilderLocalFs>()
                .add::<DataFormatRegistryImpl>()
                .add_value(EngineConfigDatafusionEmbeddedIngest::default())
                .add::<EngineProvisionerNull>();
        })
        .await;
        let source = MetadataFactory::set_polling_source()
            .fetch(fetch(&harness.source))
            .read(odf::metadata::ReadStepCsv {
                header: Some(true),
                schema: Some(odf::schema::DataSchema::new(vec![
                    odf::schema::DataField::string("city"),
                    odf::schema::DataField::i64("population"),
                ])),
                ..odf::metadata::ReadStepCsv::default()
            })
            .build();
        harness
            .create_dataset(
                MetadataFactory::dataset_snapshot()
                    .name("foo")
                    .kind(odf::DatasetKind::Root)
                    .push_event(source)
                    .build(),
            )
            .await;
        harness
    }

    /// The job is a script that ends its only run as given
    async fn with_job_ending(end: Result<PollingIngestResult, PollingIngestJobError>) -> Self {
        let harness = Self::build(|b| {
            b.add_value(PollingIngestJobScript::default())
                .add::<ScriptedPollingIngestJob>();
        })
        .await;
        *harness.job_script().end.lock().unwrap() = Some(end);
        harness
    }

    async fn build(register_job: fn(&mut CatalogBuilder)) -> Self {
        Self {
            base: JobTaskWorkerHarness::new(&["foo"], register_job).await,
            source: CsvSource::start().await,
        }
    }

    fn worker(&self) -> Arc<PollingIngestTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    fn job_script(&self) -> Arc<PollingIngestJobScript> {
        self.catalog().get_one().unwrap()
    }

    /// `options` are the fields of the spec besides its kind and target
    async fn queue_task(&self, mut options: serde_json::Value) -> ResourceID {
        options["kind"] = json!("https://kamu.dev/schemas/tasks/v1alpha1/PollingIngest");
        options["target"] = json!("Dataset:alice/foo");
        self.queue(options).await
    }

    async fn run_task(&self, id: &ResourceID) {
        self.run_with(self.worker().as_ref(), id).await;
    }

    async fn run_new_task(&self, options: serde_json::Value) -> ResourceID {
        let id = self.queue_task(options).await;
        self.run_task(&id).await;
        id
    }

    async fn plan(&self, id: &ResourceID) -> Option<PollingIngestPlanPayload> {
        self.base.plan(id).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
struct PollingIngestJobScript {
    end: Mutex<Option<Result<PollingIngestResult, PollingIngestJobError>>>,
    options: Mutex<Option<PollingIngestOptions>>,
}

#[dill::component]
#[dill::interface(dyn PollingIngestJob)]
struct ScriptedPollingIngestJob {
    script: Arc<PollingIngestJobScript>,
}

#[async_trait::async_trait]
impl PollingIngestJob for ScriptedPollingIngestJob {
    async fn run(
        &self,
        _target: &odf::DatasetHandle,
        options: PollingIngestOptions,
        _maybe_continuation: Option<Box<DataWriterMetadataState>>,
        _maybe_listener: Option<Arc<dyn PollingIngestListener>>,
        _attempt: PollingIngestJobAttempt<'_>,
    ) -> Result<PollingIngestResult, PollingIngestJobError> {
        *self.script.options.lock().unwrap() = Some(options);
        self.script.end.lock().unwrap().take().unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
