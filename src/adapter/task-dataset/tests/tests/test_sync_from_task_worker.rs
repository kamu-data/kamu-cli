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
use kamu::*;
use kamu_accounts_services::utils::AccountAuthorizationHelperImpl;
use kamu_adapter_task_dataset::*;
use kamu_core::*;
use kamu_datasets_services::{DatasetOperationGuardImpl, TransformInputsAccessCheckerImpl};
use kamu_resources::ResourceID;
use kamu_task_system::TaskErrorPayload;
use kamu_task_system_services::testing::BaseTaskServiceHarness;
use kamu_task_system_services::{TaskExecutionEnd, TaskWorker};
use odf::metadata::tasks::TaskOutcome;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use secrecy::ExposeSecret;
use serde_json::json;

use crate::tests::utils::JobTaskWorkerHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_records_what_it_commits() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let old_head = harness.head("foo").await;
    let new_head = harness.transfer_next().await;

    let id = harness.run_new_task().await;

    assert_eq!(
        harness.result::<SyncResultPayload>(&id).await,
        SyncResultPayload {
            old_block_hash: Some(old_head.clone()),
            new_block_hash: new_head.clone(),
            num_blocks: 1,
            num_records: 7,
            new_watermark: None,
        }
    );
    assert_eq!(
        harness.plan::<SyncFromPlanPayload>(&id).await,
        Some(SyncFromPlanPayload {
            expected_head: Some(old_head),
        })
    );
    assert_eq!(harness.head("foo").await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_with_nothing_new_is_a_no_op() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let head = harness.head("foo").await;
    harness.script(Transfer::UpToDate);

    let id = harness.run_new_task().await;

    assert_matches!(harness.outcome(&id).await, TaskOutcome::NoOp(_));
    assert_eq!(harness.head("foo").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_fails_when_another_writer_commits_first() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let head = harness.head("foo").await;
    harness.transfer_next().await;
    let concurrent_head = harness.race_next_commit("foo").await;

    let id = harness.run_new_task().await;

    let failed = harness.failure(&id).await;
    assert!(failed.recoverable);
    assert_eq!(
        HeadMoved::from_task_error(&failed.error.unwrap())
            .unwrap()
            .unwrap(),
        HeadMoved {
            expected_head: Some(head),
            actual_head: Some(concurrent_head.clone()),
        }
    );
    assert_eq!(harness.head("foo").await, concurrent_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_tells_each_sync_failure_by_its_message() {
    let diverged = || {
        DatasetsDivergedError {
            src_head: odf::Multihash::from_digest_sha3_256(b"src"),
            dst_head: odf::Multihash::from_digest_sha3_256(b"dst"),
            detail: None,
        }
        .into()
    };
    let refused = || odf::AccessError::Unauthorized("refused by the remote".into()).into();
    let unreachable = || InternalError::new("connection reset").into();

    for (error, message, recoverable) in [
        (
            diverged as fn() -> SyncError,
            "The histories of the local and the remote dataset have diverged",
            false,
        ),
        (refused, "The remote refused access to the dataset", false),
        (unreachable, "The sync with the remote failed", true),
    ] {
        let harness = SyncFromTaskWorkerHarness::new().await;
        let head = harness.head("foo").await;
        harness.script(Transfer::Fail(error));

        let id = harness.run_new_task().await;

        let failed = harness.failure(&id).await;
        assert_eq!(failed.message, message);
        assert_eq!(failed.recoverable, recoverable);
        assert_eq!(harness.head("foo").await, head);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_without_access_to_its_target_is_denied() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let id = harness
        .queue_by_owner(SyncFromTaskWorkerHarness::remote_spec())
        .await;
    harness.revoke(
        JobTaskWorkerHarness::OWNER,
        &JobTaskWorkerHarness::dataset_id("foo"),
    );

    harness.run(&id).await;

    harness.assert_denied(&id, "foo").await;
    assert!(harness.transfers().is_empty());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_sends_the_credentials_it_names() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    harness.script(Transfer::UpToDate);
    let id = harness.queue_with_owners_token().await;

    harness.run(&id).await;

    let transfers = harness.transfers();
    let [(remote_ref, access)] = transfers.as_slice() else {
        panic!("Expected one transfer, got {}", transfers.len());
    };
    assert_eq!(
        remote_ref.to_string(),
        SyncFromTaskWorkerHarness::REMOTE_URL
    );
    let odf::dataset::RemoteAccess::HttpHeaders(headers) = access else {
        panic!("Expected headers, got {access:?}");
    };
    assert_eq!(headers[http::header::AUTHORIZATION], "Bearer s3cret");
    // Neither the spec nor the conditions of the task hold the value
    let task = harness.task(&id).await;
    assert!(!format!("{task:?}").contains("s3cret"));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_whose_credential_is_gone_fails_for_good() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let id = harness.queue_with_owners_token().await;
    harness
        .add_secret_set(JobTaskWorkerHarness::OWNER, "remotes", [("OTHER", "value")])
        .await;

    harness.run(&id).await;

    let failed = harness.failure(&id).await;
    assert_eq!(
        failed.message,
        "A credential that the task names does not exist, or the task may not use it"
    );
    assert!(!failed.recoverable);
    assert!(harness.transfers().is_empty());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_sends_each_kind_of_credentials() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    harness.script(Transfer::UpToDate);
    harness
        .add_secret_set(
            JobTaskWorkerHarness::OWNER,
            "remotes",
            [
                ("ACCESS", "AK"),
                ("SECRET", "SK"),
                ("API_KEY", "k1"),
                ("TENANT", "acme"),
            ],
        )
        .await;
    let value = |path: &str| json!({"type": "SecretSet", "name": "remotes", "path": path});

    for (url, auth, expected) in [
        (
            "s3://bucket/foo/",
            json!({"kind": "Aws", "region": "us-west-2", "accessKey": value("ACCESS"), "secretKey": value("SECRET")}),
            "S3 region=Some(\"us-west-2\") keys=AK:SK",
        ),
        (
            "s3://bucket/foo/",
            json!({"kind": "Aws", "region": "us-west-2"}),
            "S3 region=Some(\"us-west-2\") unsigned",
        ),
        (
            SyncFromTaskWorkerHarness::REMOTE_URL,
            json!({"kind": "Headers", "headers": [
                {"name": "x-api-key", "value": value("API_KEY")},
                {"name": "x-tenant", "value": value("TENANT")},
            ]}),
            "x-api-key=k1; x-tenant=acme",
        ),
    ] {
        let id = harness
            .queue_by_owner(SyncFromTaskWorkerHarness::spec(url, Some(auth)))
            .await;
        harness.run(&id).await;

        let (_, access) = harness.transfers().pop().unwrap();
        assert_eq!(SyncFromTaskWorkerHarness::describe(&access), expected);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_whose_credential_is_no_header_value_fails_for_good() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    harness
        .add_secret_set(
            JobTaskWorkerHarness::OWNER,
            "remotes",
            [("TOKEN", "line\nbreak")],
        )
        .await;
    let bearer = json!({
        "kind": "Bearer",
        "token": {"type": "SecretSet", "name": "remotes", "path": "TOKEN"},
    });
    let id = harness
        .queue_by_owner(SyncFromTaskWorkerHarness::spec(
            SyncFromTaskWorkerHarness::REMOTE_URL,
            Some(bearer),
        ))
        .await;

    harness.run(&id).await;

    let failed = harness.failure(&id).await;
    assert_eq!(
        failed.message,
        "A credential is not a valid value of an HTTP header"
    );
    assert!(!failed.recoverable);
    assert!(harness.transfers().is_empty());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Without `auth`, only the node's own tasks and administrators use what the
/// node has access to
#[tokio::test]
async fn test_sync_from_task_without_credentials_uses_the_nodes_only_when_allowed() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    harness.script(Transfer::UpToDate);
    let spec = SyncFromTaskWorkerHarness::remote_spec;

    for id in [
        harness.queue(spec()).await,
        harness.queue_as_flow(spec()).await,
        harness.queue_by_owner(spec()).await,
    ] {
        harness.run(&id).await;
    }

    let accesses: Vec<_> = harness
        .transfers()
        .into_iter()
        .map(|(_, access)| access)
        .collect();
    assert_matches!(
        accesses.as_slice(),
        [
            odf::dataset::RemoteAccess::Node,
            odf::dataset::RemoteAccess::Node,
            odf::dataset::RemoteAccess::Anonymous,
        ]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_of_an_administrator_who_lost_the_role_is_refused() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let id = harness
        .queue(SyncFromTaskWorkerHarness::spec("file:///remote/foo", None))
        .await;
    harness.revoke_admin(BaseTaskServiceHarness::ADMIN).await;

    harness.run(&id).await;

    let failed = harness.failure(&id).await;
    assert!(
        failed.message.starts_with(
            "The task may not sync: a 'file' URL may reach what only the node may use"
        ),
        "{}",
        failed.message
    );
    assert!(!failed.recoverable);
    assert!(harness.transfers().is_empty());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_whose_commit_was_interrupted_runs_again() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let head = harness.head("foo").await;
    harness.transfer_next().await;
    let id = harness.queue_task().await;
    harness.request_deletion_during_next_finish(id);

    // The second run finds the request that interrupted the first one
    harness.run(&id).await;

    harness.assert_cancelled(&id).await;
    assert_eq!(harness.head("foo").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_from_task_cancelled_before_its_transfer_transfers_nothing() {
    let harness = SyncFromTaskWorkerHarness::new().await;
    let head = harness.head("foo").await;
    harness.transfer_next().await;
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
    assert!(harness.transfers().is_empty());
    assert_eq!(harness.head("foo").await, head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `SyncFrom` tasks into root `foo`, owned by `alice`, run by the real job over
/// a scripted transfer
#[oop::extend(JobTaskWorkerHarness, base)]
struct SyncFromTaskWorkerHarness {
    base: JobTaskWorkerHarness,
}

impl SyncFromTaskWorkerHarness {
    const REMOTE_URL: &str = "odf+https://remote.example/foo";

    /// `foo` has a `Seed` and a schema
    async fn new() -> Self {
        let base = JobTaskWorkerHarness::new(&["foo"], |b| {
            JobTaskWorkerHarness::register_datasets(b);
            b.add::<SyncFromJobImpl>()
                .add_value(SyncScript::default())
                .add::<ScriptedSyncService>()
                .add::<AccountAuthorizationHelperImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add::<TransformInputsAccessCheckerImpl>();
        })
        .await;
        let harness = Self { base };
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

    fn worker(&self) -> Arc<SyncFromTaskWorker> {
        self.catalog().get_one().unwrap()
    }

    fn sync_script(&self) -> Arc<SyncScript> {
        self.catalog().get_one().unwrap()
    }

    /// How every transfer from now on ends
    fn script(&self, transfer: Transfer) {
        *self.sync_script().next.lock().unwrap() = Some(transfer);
    }

    /// Transfers end with a block stored after `HEAD` of `foo`; returns it
    async fn transfer_next(&self) -> odf::Multihash {
        let new_head = self.store_info_block("foo").await;
        self.script(Transfer::To(new_head.clone()));
        new_head
    }

    /// The remote and the credentials of each transfer so far
    fn transfers(&self) -> Vec<(odf::DatasetRefRemote, odf::dataset::RemoteAccess)> {
        self.sync_script().requests.lock().unwrap().clone()
    }

    fn spec(url: &str, maybe_auth: Option<serde_json::Value>) -> serde_json::Value {
        let mut source = json!({"url": url});
        if let Some(auth) = maybe_auth {
            source["auth"] = auth;
        }
        json!({"kind": "SyncFrom", "target": "Dataset:alice/foo", "source": source})
    }

    /// A task of [`JobTaskWorkerHarness::OWNER`] with a bearer token from the
    /// owner's set `remotes`, which holds `s3cret`
    async fn queue_with_owners_token(&self) -> ResourceID {
        self.add_secret_set(
            JobTaskWorkerHarness::OWNER,
            "remotes",
            [("TOKEN", "s3cret")],
        )
        .await;
        let bearer = json!({
            "kind": "Bearer",
            "token": {"type": "SecretSet", "name": "remotes", "path": "TOKEN"},
        });
        self.queue_by_owner(Self::spec(Self::REMOTE_URL, Some(bearer)))
            .await
    }

    /// The credentials of a transfer, values shown
    fn describe(access: &odf::dataset::RemoteAccess) -> String {
        match access {
            odf::dataset::RemoteAccess::Node => "node".to_string(),
            odf::dataset::RemoteAccess::Anonymous => "anonymous".to_string(),
            odf::dataset::RemoteAccess::HttpHeaders(headers) => headers
                .iter()
                .map(|(name, value)| format!("{name}={}", value.to_str().unwrap()))
                .collect::<Vec<_>>()
                .join("; "),
            odf::dataset::RemoteAccess::S3(s3) => {
                let keys = match &s3.keys {
                    Some(keys) => format!(
                        "keys={}:{}",
                        keys.access_key.expose_secret(),
                        keys.secret_key.expose_secret()
                    ),
                    None => "unsigned".to_string(),
                };
                format!("S3 region={:?} {keys}", s3.region)
            }
        }
    }

    /// Of [`Self::REMOTE_URL`], without credentials
    fn remote_spec() -> serde_json::Value {
        Self::spec(Self::REMOTE_URL, None)
    }

    /// [`Self::remote_spec`], applied by an administrator
    async fn queue_task(&self) -> ResourceID {
        self.queue(Self::remote_spec()).await
    }

    /// Runs the queued task to its end
    async fn run(&self, id: &ResourceID) {
        self.run_with(self.worker().as_ref(), id).await;
    }

    async fn run_new_task(&self) -> ResourceID {
        let id = self.queue_task().await;
        self.run(&id).await;
        id
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone)]
enum Transfer {
    UpToDate,
    /// Up to a block already stored
    To(odf::Multihash),
    Fail(fn() -> SyncError),
}

/// What [`ScriptedSyncService`] answers, and what it was asked
#[derive(Default)]
struct SyncScript {
    next: Mutex<Option<Transfer>>,
    requests: Mutex<Vec<(odf::DatasetRefRemote, odf::dataset::RemoteAccess)>>,
}

#[dill::component]
#[dill::interface(dyn SyncService)]
struct ScriptedSyncService {
    script: Arc<SyncScript>,
}

#[async_trait::async_trait]
impl SyncService for ScriptedSyncService {
    async fn sync_to(
        &self,
        _request: SyncToRequest,
        _options: SyncOptions,
        _listener: Option<Arc<dyn SyncListener>>,
    ) -> Result<SyncResult, SyncError> {
        unreachable!("A pull pushes nothing")
    }

    async fn sync_from(
        &self,
        request: SyncFromRequest,
        _options: SyncOptions,
        _listener: Option<Arc<dyn SyncListener>>,
    ) -> Result<SyncFromTransfer, SyncError> {
        self.script
            .requests
            .lock()
            .unwrap()
            .push((request.src, request.src_access));
        let transfer = self
            .script
            .next
            .lock()
            .unwrap()
            .clone()
            .expect("No transfer is scripted");
        let SyncFromTarget::Existing {
            dataset,
            expected_head,
        } = request.dst
        else {
            panic!("A task pulls into an existing dataset only");
        };
        match transfer {
            Transfer::UpToDate => Ok(SyncFromTransfer::UpToDate),
            Transfer::To(new_head) => Ok(SyncFromTransfer::Transferred(SyncFromTransferred {
                target: SyncFromTransferredTarget::Existing {
                    dataset,
                    expected_head,
                },
                new_head,
                num_blocks: 1,
                increment: odf::dataset::MetadataChainIncrementInterval {
                    num_blocks: 1,
                    num_records: 7,
                    updated_watermark: None,
                },
            })),
            Transfer::Fail(error) => Err(error()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
