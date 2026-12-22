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

use database_common::transaction;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_adapter_task_dataset::*;
use kamu_configuration::ConfigValueResolver;
use kamu_core::*;
use kamu_resources::ResourceID;
use kamu_task_system::{TaskDefinition, TaskError, TaskOutcome, TaskRunner};
use pretty_assertions::assert_eq;

use crate::tests::utils::JobTaskWorkerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_records_what_it_committed() {
    let harness = PushDatasetTaskRunnerHarness::new().await;
    let new_head = odf::Multihash::from_digest_sha3_256(b"new");
    harness.script(Ok(SyncResult::Updated {
        old_head: None,
        new_head: new_head.clone(),
        num_blocks: 2,
        increment: odf::dataset::MetadataChainIncrementInterval {
            num_blocks: 2,
            num_records: 5,
            updated_watermark: None,
        },
    }));

    let outcome = harness.push_without_credentials().await;

    assert_eq!(
        TaskOutcome::Success(
            TaskResultDatasetPush {
                sync_result: Some(SyncResultPayload {
                    old_block_hash: None,
                    new_block_hash: new_head,
                    num_blocks: 2,
                    num_records: 5,
                    new_watermark: None,
                }),
            }
            .into_task_result()
        ),
        outcome
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_to_remote_at_the_head_records_no_commit() {
    let harness = PushDatasetTaskRunnerHarness::new().await;
    harness.script(Ok(SyncResult::UpToDate));

    let outcome = harness.push_without_credentials().await;

    assert_eq!(
        TaskOutcome::Success(TaskResultDatasetPush { sync_result: None }.into_task_result()),
        outcome
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_sends_only_the_credentials_it_names() {
    let harness = PushDatasetTaskRunnerHarness::new().await;
    let token = harness.add_owners_token("s3cret").await;

    for (auth, authorization) in [(None, None), (Some(token), Some("Bearer s3cret"))] {
        harness.script(Ok(SyncResult::UpToDate));
        harness
            .run_push(PushDatasetTaskRunnerHarness::REMOTE_URL, auth)
            .await;

        assert_eq!(
            Some((
                PushDatasetTaskRunnerHarness::REMOTE_URL.to_string(),
                authorization.map(ToString::to_string)
            )),
            harness.last_transfer()
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_failures_are_recorded_as_by_push_tasks() {
    let harness = PushDatasetTaskRunnerHarness::new().await;

    for (error, message, recoverable) in [
        (
            SyncError::Access(odf::AccessError::Unauthorized("no token".into())),
            "The remote refused access to the dataset",
            false,
        ),
        (
            SyncError::Internal(InternalError::new("connection reset")),
            "The sync with the remote failed",
            true,
        ),
    ] {
        harness.script(Err(SyncToJobError::Sync(error)));

        let outcome = harness.push_without_credentials().await;

        assert_eq!(
            TaskOutcome::Failed(TaskError::general(message, recoverable)),
            outcome
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_to_local_address_fails_without_a_transfer() {
    let harness = PushDatasetTaskRunnerHarness::new().await;

    // Even an administrator's push may not use the node's disk
    for started_by_administrator in [false, true] {
        let outcome = harness
            .run_push_started_by("file:///var/lib/kamu/foo/", started_by_administrator)
            .await;

        assert_eq!(
            TaskOutcome::Failed(TaskError::general(
                "The task may not sync: a 'file' URL may reach what only the node may use, such \
                 as its disk; this sync may use 'odf+http', 'odf+https', 's3', 's3+http', \
                 's3+https'",
                false
            )),
            outcome,
            "started_by_administrator={started_by_administrator}"
        );
        assert_eq!(None, harness.last_transfer());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_to_a_private_address_needs_an_administrator_to_start_it() {
    let harness = PushDatasetTaskRunnerHarness::new().await;
    let url = "odf+http://10.0.0.5/foo";

    let outcome = harness.run_push_started_by(url, false).await;

    assert_eq!(
        TaskOutcome::Failed(TaskError::general(
            "The task may not sync: 10.0.0.5 is not a public address; this sync may not reach it",
            false
        )),
        outcome
    );
    assert_matches!(harness.last_transfer_access(), None);

    harness.script(Ok(SyncResult::UpToDate));
    harness.run_push_started_by(url, true).await;

    // Any address, but not the node's credentials
    assert_matches!(
        harness.last_transfer_access(),
        Some(odf::dataset::RemoteAccess {
            credentials: odf::dataset::RemoteCredentials::Anonymous,
            addresses: odf::dataset::RemoteAddresses::Any,
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_push_whose_credential_is_gone_fails_unrecoverably() {
    let harness = PushDatasetTaskRunnerHarness::new().await;
    let token = harness.add_owners_token("s3cret").await;
    harness.drop_owners_token().await;

    let outcome = harness
        .run_push(PushDatasetTaskRunnerHarness::REMOTE_URL, Some(token))
        .await;

    assert_eq!(
        TaskOutcome::Failed(TaskError::general(
            "A credential that the task names does not exist, or the task may not use it",
            false
        )),
        outcome
    );
    assert_eq!(None, harness.last_transfer());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Pushes of `foo`, owned by `alice`, by the runner of the legacy task
/// system, over a scripted job
#[oop::extend(JobTaskWorkerHarness, base)]
struct PushDatasetTaskRunnerHarness {
    base: JobTaskWorkerHarness,
}

impl PushDatasetTaskRunnerHarness {
    const REMOTE_URL: &str = "odf+https://remote.example/foo";
    const SECRET_SET: &str = "remotes";

    async fn new() -> Self {
        let base = JobTaskWorkerHarness::new(&["foo"], |b| {
            b.add_value(PushScript::default())
                .add::<ScriptedSyncToJob>()
                .add::<PushDatasetTaskRunner>();
        })
        .await;
        Self { base }
    }

    fn push_script(&self) -> Arc<PushScript> {
        self.catalog().get_one().unwrap()
    }

    fn script(&self, result: Result<SyncResult, SyncToJobError>) {
        *self.push_script().next.lock().unwrap() = Some(result);
    }

    /// The URL of the last transfer, with the `Authorization` header it sent
    /// if any
    fn last_transfer(&self) -> Option<(String, Option<String>)> {
        let (url, access) = self.push_script().last_request.lock().unwrap().take()?;
        let authorization = match &access.credentials {
            odf::dataset::RemoteCredentials::Anonymous => None,
            odf::dataset::RemoteCredentials::HttpHeaders(headers) => Some(
                headers[http::header::AUTHORIZATION]
                    .to_str()
                    .unwrap()
                    .to_string(),
            ),
            odf::dataset::RemoteCredentials::Node | odf::dataset::RemoteCredentials::S3(_) => {
                panic!("Expected HTTP credentials or none, got {access:?}")
            }
        };
        Some((url, authorization))
    }

    /// The credentials of the last transfer and the addresses it could reach
    fn last_transfer_access(&self) -> Option<odf::dataset::RemoteAccess> {
        let (_, access) = self.push_script().last_request.lock().unwrap().take()?;
        Some(access)
    }

    /// A bearer token from the owner's secret set, as a flow holds it
    async fn add_owners_token(&self, token: &str) -> odf::metadata::tasks::SyncAuth {
        let set_id = self
            .add_secret_set(
                JobTaskWorkerHarness::OWNER,
                Self::SECRET_SET,
                [("TOKEN", token)],
            )
            .await;
        let handle = self.value_handle(set_id, "TOKEN").await;
        odf::metadata::tasks::SyncAuth::Bearer(odf::metadata::tasks::SyncAuthBearer {
            token: handle,
        })
    }

    /// The owner's secret set keeps another value only
    async fn drop_owners_token(&self) {
        self.add_secret_set(
            JobTaskWorkerHarness::OWNER,
            Self::SECRET_SET,
            [("OTHER", "value")],
        )
        .await;
    }

    async fn value_handle(
        &self,
        set_id: ResourceID,
        path: &str,
    ) -> odf::metadata::config::ValueHandle {
        let value_ref = odf::metadata::config::ValueRef {
            account: None,
            id: Some(set_id),
            r#type: None,
            name: None,
            path: Some(path.to_string()),
        };
        let owner_id = odf::ResourceOwnerHandle::new_test(JobTaskWorkerHarness::OWNER).did;
        transaction!(
            #[catalog(self.catalog())]
            |config_value_resolver: Arc<dyn ConfigValueResolver>| -> Result<_, InternalError> {
                config_value_resolver
                    .resolve_value_handle(
                        &Principal::Node.handle().int_err()?,
                        &value_ref,
                        &owner_id,
                    )
                    .await
                    .int_err()
            }
        )
        .unwrap()
    }

    /// A push to [`Self::REMOTE_URL`] without `auth`
    async fn push_without_credentials(&self) -> TaskOutcome {
        self.run_push(Self::REMOTE_URL, None).await
    }

    async fn run_push(
        &self,
        url: &str,
        auth: Option<odf::metadata::tasks::SyncAuth>,
    ) -> TaskOutcome {
        self.run_push_with(url, auth, false).await
    }

    /// A push without `auth`, as an administrator started it or someone else
    async fn run_push_started_by(&self, url: &str, started_by_administrator: bool) -> TaskOutcome {
        self.run_push_with(url, None, started_by_administrator)
            .await
    }

    async fn run_push_with(
        &self,
        url: &str,
        auth: Option<odf::metadata::tasks::SyncAuth>,
        started_by_administrator: bool,
    ) -> TaskOutcome {
        let runner: Arc<PushDatasetTaskRunner> = self.catalog().get_one().unwrap();
        let task_definition = TaskDefinition::new(TaskDefinitionDatasetPush {
            target: odf::DatasetHandle::new(
                JobTaskWorkerHarness::dataset_id("foo"),
                odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("foo")),
                odf::DatasetKind::Root,
            ),
            destination: odf::metadata::tasks::SyncEndpoint {
                url: url.to_string(),
                auth,
            },
            force: false,
            create_if_not_exists: true,
            started_by_administrator,
        });
        runner.run_task(task_definition).await.unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What [`ScriptedSyncToJob`] answers, and what it was asked last
#[derive(Default)]
struct PushScript {
    next: Mutex<Option<Result<SyncResult, SyncToJobError>>>,
    last_request: Mutex<Option<(String, odf::dataset::RemoteAccess)>>,
}

#[dill::component]
#[dill::interface(dyn SyncToJob)]
struct ScriptedSyncToJob {
    script: Arc<PushScript>,
}

#[async_trait::async_trait]
impl SyncToJob for ScriptedSyncToJob {
    async fn run(
        &self,
        _src: &odf::DatasetHandle,
        dst: odf::DatasetRefRemote,
        dst_access: &odf::dataset::RemoteAccess,
        _options: SyncOptions,
        _maybe_listener: Option<Arc<dyn SyncListener>>,
        _attempt: SyncToJobAttempt<'_>,
    ) -> Result<SyncResult, SyncToJobError> {
        *self.script.last_request.lock().unwrap() = Some((dst.to_string(), dst_access.clone()));
        self.script
            .next
            .lock()
            .unwrap()
            .take()
            .expect("No push is scripted")
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
