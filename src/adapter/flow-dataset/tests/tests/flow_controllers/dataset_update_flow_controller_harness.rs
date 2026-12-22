// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::Utc;
use kamu_accounts::TEST_ACCOUNT_ID;
use kamu_adapter_task_dataset::{
    DatasetRefMovedError,
    HeadMoved,
    RewrittenChain,
    SyncResultPayload,
    TaskErrorDatasetCommit,
    TaskResultDatasetUpdate,
};
use kamu_core::{
    AmbiguousPullSourceError,
    CompactionResult,
    DatasetUpdateKind,
    DatasetUpdateKindResolver,
    MockDatasetUpdateKindResolver,
    MockRemoteDatasetUrlResolver,
    PullResultUpToDate,
    RemoteDatasetByIdUnsupportedError,
    RemoteDatasetUrlResolver,
    RepositoryNotFoundError,
    ResolveDatasetUpdateKindError,
};
use kamu_datasets::DatasetEntry;
use kamu_datasets_services::testing::FakeDatasetEntryService;
use kamu_flow_system::*;
use kamu_flow_system_inmem::*;
use kamu_task_system::{
    LogicalPlan,
    TaskError,
    TaskErrorPayload,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpec,
    TaskResourceSpecInput,
    TaskResult,
};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use time_source::SystemTimeSourceDefault;
use wakeup_listener::WakeupListenerMetrics;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type ResolveUpdateKind = fn() -> Result<DatasetUpdateKind, ResolveDatasetUpdateKindError>;

/// Runs the controller of a flow type that updates a dataset
pub struct DatasetUpdateFlowControllerHarness {
    controller: Arc<dyn FlowController>,
    dataset_entry_service: Arc<FakeDatasetEntryService>,
    flow_event_store: Arc<dyn FlowEventStore>,
}

impl DatasetUpdateFlowControllerHarness {
    /// `register_controller` adds the controller and what only it needs.
    /// Without `maybe_resolve`, the kind of update must not be asked
    pub fn new(
        mock_flow_sensor_dispatcher: MockFlowSensorDispatcher,
        maybe_resolve: Option<ResolveUpdateKind>,
        register_controller: impl FnOnce(&mut dill::CatalogBuilder),
    ) -> Self {
        let mut mock_dataset_update_kind_resolver = MockDatasetUpdateKindResolver::new();
        if let Some(resolve) = maybe_resolve {
            mock_dataset_update_kind_resolver
                .expect_resolve_update_kind()
                .times(1)
                .returning(move |_| resolve());
        }

        let mut b = dill::CatalogBuilder::new();
        b.add::<InMemoryFlowEventStore>()
            .add::<InMemoryFlowSystemEventBridge>()
            .add::<InMemoryWakeupHub>()
            .add::<WakeupListenerMetrics>()
            .add_value(mock_flow_sensor_dispatcher)
            .bind::<dyn FlowSensorDispatcher, MockFlowSensorDispatcher>()
            .add_value(mock_dataset_update_kind_resolver)
            .bind::<dyn DatasetUpdateKindResolver, MockDatasetUpdateKindResolver>()
            .add::<FakeDatasetEntryService>()
            .add_value(Self::call_free_url_resolver())
            .bind::<dyn RemoteDatasetUrlResolver, MockRemoteDatasetUrlResolver>()
            .add::<SystemTimeSourceDefault>();
        register_controller(&mut b);

        let catalog = b.build();
        Self {
            controller: catalog.get_one().unwrap(),
            dataset_entry_service: catalog.get_one().unwrap(),
            flow_event_store: catalog.get_one().unwrap(),
        }
    }

    /// Resolves a URL reference as it is, and finds the account of no alias.
    /// Refuses a reference by ID, and knows no repository named
    /// [`Self::UNKNOWN_REPO`]
    fn call_free_url_resolver() -> MockRemoteDatasetUrlResolver {
        let mut mock = MockRemoteDatasetUrlResolver::new();
        mock.expect_resolve_dataset_url_without_calls()
            .returning(|remote_ref| match remote_ref {
                odf::DatasetRefRemote::Url(url) => Ok(Some(url.as_ref().clone())),
                odf::DatasetRefRemote::ID(..) => Err(RemoteDatasetByIdUnsupportedError {
                    remote_ref: remote_ref.clone(),
                }
                .into()),
                odf::DatasetRefRemote::Alias(alias)
                    if alias.repo_name.as_str() == Self::UNKNOWN_REPO =>
                {
                    Err(RepositoryNotFoundError {
                        repo_name: alias.repo_name.clone(),
                    }
                    .into())
                }
                odf::DatasetRefRemote::Alias(_) | odf::DatasetRefRemote::Handle(_) => Ok(None),
            });
        mock
    }

    const UNKNOWN_REPO: &str = "unknown";

    pub fn controller(&self) -> &dyn FlowController {
        self.controller.as_ref()
    }

    pub fn add_dataset(&self, owner: &str, name: &str, kind: odf::DatasetKind) -> odf::DatasetID {
        let dataset_id = odf::DatasetID::new_seeded_ed25519(name.as_bytes());
        let owner = odf::ResourceOwnerHandle::new_test(owner);
        self.dataset_entry_service.add_entry(DatasetEntry::new(
            dataset_id.clone(),
            DatasetEntry::generate_resource_id(),
            owner.did,
            owner.name,
            odf::DatasetName::new_unchecked(name),
            Utc::now(),
            kind,
        ));
        dataset_id
    }

    pub async fn make_flow(
        &self,
        flow_id: FlowID,
        flow_binding: FlowBinding,
        maybe_config_snapshot: Option<FlowConfigurationRule>,
    ) -> FlowState {
        let mut flow = Flow::new(
            Utc::now(),
            flow_id,
            flow_binding,
            FlowActivationCause::Manual(FlowActivationCauseManual {
                activation_time: Utc::now(),
                initiator_account_id: TEST_ACCOUNT_ID.clone(),
            }),
            maybe_config_snapshot,
            None,
        );
        flow.save(self.flow_event_store.as_ref()).await.unwrap();
        flow.into()
    }

    pub async fn build_task_logical_plan(&self, flow_state: &FlowState) -> LogicalPlan {
        self.controller
            .build_task_logical_plan(flow_state)
            .await
            .unwrap()
    }

    pub async fn build_task_request(&self, flow_state: &FlowState) -> Option<FlowTaskRequest> {
        self.controller
            .build_task_request(flow_state)
            .await
            .unwrap()
    }

    pub async fn propagate_success(&self, flow_state: &FlowState, task_result: TaskResult) {
        self.controller
            .propagate_success(flow_state, &task_result, Utc::now())
            .await
            .unwrap();
    }

    pub async fn map_task_outcome(
        &self,
        flow_state: &FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> TaskOutcome {
        self.controller
            .map_task_outcome(flow_state, outcome)
            .await
            .unwrap()
    }

    pub fn failed(
        recoverable: bool,
        error: Option<odf::metadata::tasks::TaskError>,
    ) -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
            message: "The update failed".to_string(),
            recoverable,
            error,
        })
    }

    /// What a compaction or a reset to metadata did, as its task records it and
    /// as its flow does
    pub fn rewritten_chain() -> (RewrittenChain, CompactionResult) {
        let old_head = odf::Multihash::from_digest_sha3_256(b"old");
        let new_head = odf::Multihash::from_digest_sha3_256(b"new");
        (
            RewrittenChain {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
                old_num_blocks: 7,
                new_num_blocks: 5,
            },
            CompactionResult::Success {
                old_head,
                new_head,
                old_num_blocks: 7,
                new_num_blocks: 5,
            },
        )
    }

    /// The URL that [`Self::synced_from_url`] pulls from
    pub const PULL_URL: &str = "https://example.com/foo/";

    /// The dataset has a pull alias that is a URL
    pub fn synced_from_url() -> ResolveUpdateKind {
        || {
            Ok(DatasetUpdateKind::SyncFrom {
                remote_ref: Self::PULL_URL.parse().unwrap(),
            })
        }
    }

    /// Pull sources that a flow leaves to the legacy task system: an alias that
    /// becomes a URL only by asking the remote, one by ID, one of a repository
    /// the node does not know, a URL that a task may not hold, and several
    /// aliases
    pub fn legacy_pull_sources() -> [ResolveUpdateKind; 5] {
        [
            || {
                Ok(DatasetUpdateKind::SyncFrom {
                    remote_ref: "remote/foo".parse().unwrap(),
                })
            },
            || {
                Ok(DatasetUpdateKind::SyncFrom {
                    remote_ref: odf::DatasetRefRemote::ID(
                        None,
                        odf::DatasetID::new_seeded_ed25519(b"remote"),
                    ),
                })
            },
            || {
                Ok(DatasetUpdateKind::SyncFrom {
                    remote_ref: format!("{}/foo", Self::UNKNOWN_REPO).parse().unwrap(),
                })
            },
            || {
                Ok(DatasetUpdateKind::SyncFrom {
                    remote_ref: "https://example.com/foo?token=secret".parse().unwrap(),
                })
            },
            || Err(AmbiguousPullSourceError.into()),
        ]
    }

    /// The ODF spec of a task, which a canonical spec of the task system wraps
    pub fn odf_spec(spec: &TaskResourceSpecInput) -> &odf::metadata::tasks::TaskSpec {
        let TaskResourceSpecInput::Canonical(TaskResourceSpec::Odf(odf_spec)) = spec else {
            panic!("Not a canonical ODF spec: {spec:?}");
        };
        odf_spec
    }

    /// Checks the task of a flow of `dataset_id`, a dataset that
    /// [`Self::synced_from_url`] describes
    pub fn assert_sync_from_task(task: &FlowTaskRequest, dataset_id: &odf::DatasetID) {
        pretty_assertions::assert_eq!(task.account, odf::ResourceOwnerHandle::new_test("alice"));
        let odf::metadata::tasks::TaskSpec::SyncFrom(spec) = Self::odf_spec(&task.spec) else {
            panic!("Not a canonical pull: {:?}", task.spec);
        };
        let target = spec.target.as_ref().unwrap();
        assert_eq!(target.did, *dataset_id);
        assert_eq!(target.account, task.account);
        pretty_assertions::assert_eq!(
            spec.source,
            odf::metadata::tasks::SyncEndpoint {
                url: Self::PULL_URL.to_string(),
                auth: None,
            }
        );
        assert_eq!(spec.force, None);
    }

    /// The outcomes of a `SyncFrom` task, with what they map to
    pub fn sync_outcomes() -> [(odf::metadata::tasks::TaskOutcome, TaskOutcome); 2] {
        let new_head = odf::Multihash::from_digest_sha3_256(b"new");
        [None, Some(odf::Multihash::from_digest_sha3_256(b"old"))].map(|old_head| {
            (
                TaskPayload::to_success(&SyncResultPayload {
                    old_block_hash: old_head.clone(),
                    new_block_hash: new_head.clone(),
                    num_blocks: 2,
                    num_records: 5,
                    new_watermark: None,
                })
                .unwrap(),
                TaskOutcome::Success(
                    TaskResultDatasetUpdate::Updated {
                        old_head,
                        new_head: new_head.clone(),
                        has_more: false,
                        increment: odf::dataset::MetadataChainIncrementInterval {
                            num_blocks: 2,
                            num_records: 5,
                            updated_watermark: None,
                        },
                    }
                    .into_task_result(),
                ),
            )
        })
    }

    /// A `NoOp` of the task of a dataset that [`Self::synced_from_url`]
    /// describes, as its flow records it
    pub async fn map_synced_no_op(&self, flow_state: &FlowState) -> TaskOutcome {
        self.map_task_outcome(
            flow_state,
            odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {}),
        )
        .await
    }

    pub fn synced_up_to_date() -> TaskOutcome {
        TaskOutcome::Success(
            TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::Sync).into_task_result(),
        )
    }

    /// Outcomes that every update of `dataset_id` maps alike, with what they map
    /// to
    pub fn common_outcomes(
        dataset_id: &odf::DatasetID,
    ) -> [(odf::metadata::tasks::TaskOutcome, TaskOutcome); 3] {
        let expected_head = odf::Multihash::from_digest_sha3_256(b"expected");
        let actual_head = odf::Multihash::from_digest_sha3_256(b"actual");
        let head_moved = HeadMoved {
            expected_head: Some(expected_head.clone()),
            actual_head: Some(actual_head.clone()),
        };

        [
            (
                Self::failed(true, Some(head_moved.to_task_error().unwrap())),
                TaskOutcome::Failed(
                    TaskErrorDatasetCommit::RefMoved(DatasetRefMovedError {
                        dataset_id: dataset_id.clone(),
                        block_ref: odf::BlockRef::Head,
                        expected_block_hash: Some(expected_head),
                        actual_block_hash: Some(actual_head),
                    })
                    .into_task_error(),
                ),
            ),
            (
                Self::failed(true, None),
                TaskOutcome::Failed(TaskError::general("The update failed", true)),
            ),
            (
                odf::metadata::tasks::TaskOutcome::Cancelled(
                    odf::metadata::tasks::TaskOutcomeCancelled {},
                ),
                TaskOutcome::Cancelled,
            ),
        ]
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
