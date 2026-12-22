// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;

use async_graphql::value;
use chrono::{DateTime, Duration, DurationRound, Utc};
use indoc::indoc;
use kamu::{PollingIngestPlannerImpl, TransformPlannerImpl};
use kamu_accounts::{CurrentAccountSubject, DEFAULT_ACCOUNT_NAME_STR};
use kamu_adapter_flow_dataset::*;
use kamu_adapter_flow_webhook::webhook_deliver_binding;
use kamu_configuration::{
    ConfigValueNotFoundError,
    ConfigValueResolver,
    GetConfigValueError,
    ResolveValueHandleError,
    SecretSetResource,
};
use kamu_core::{
    DatasetUpdateKindResolver,
    MockDatasetUpdateKindResolver,
    MockRemoteDatasetUrlResolver,
    RemoteDatasetUrlResolver,
    TenancyConfig,
};
use kamu_datasets::{
    DatasetIncrementQueryService,
    DeleteDatasetUseCase,
    MockDatasetIncrementQueryService,
};
use kamu_datasets_services::DeleteDatasetUseCaseImpl;
use kamu_datasets_services::testing::FakeDependencyGraphIndexer;
use kamu_flow_system::*;
use kamu_resources::ResourceSchemaProvider;
use kamu_task_system::*;
use kamu_task_system_inmem::{InMemoryTaskEventStore, InMemoryTaskQueueWakeupSource};
use kamu_task_system_services::{SyncEndpointResolverImpl, TaskSchedulerImpl};
use kamu_webhooks::*;
use kamu_webhooks_inmem::{
    InMemoryWebhookSubscriptionEventStore,
    InMemoryWebhookWatermarkRepository,
};
use messaging_outbox::{MessageDispatcherT, Outbox, OutboxExt};
use secrecy::SecretString;
use time_source::{SystemTimeSource, SystemTimeSourceProvider, SystemTimeSourceStub};
use wakeup_listener::WakeupListenerConfig;

use crate::utils::{BaseGQLDatasetHarness, BaseGQLFlowHarness, GraphQLQueryRequest};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseGQLFlowHarness, base_gql_flow_harness)]
pub struct BaseGQLFlowRunsHarness {
    base_gql_flow_harness: BaseGQLFlowHarness,
}

#[derive(Default)]
pub struct FlowRunsHarnessOverrides {
    pub dataset_changes_mock: Option<MockDatasetIncrementQueryService>,
}

/// Block a triggered reset flow moves the dataset head to
#[derive(Clone, Copy)]
pub enum ResetFlowMode<'a> {
    Custom { new_head_hash: &'a odf::Multihash },
    ToSeed,
}

impl ResetFlowMode<'_> {
    fn to_input_value(self) -> async_graphql::Value {
        match self {
            Self::Custom { new_head_hash } => value!({
                "custom": { "newHeadHash": new_head_hash.to_string() }
            }),
            Self::ToSeed => value!({ "toSeed": {} }),
        }
    }
}

impl BaseGQLFlowRunsHarness {
    pub async fn new(base_gql_harness: BaseGQLDatasetHarness, runs_catalog: dill::Catalog) -> Self {
        let base_gql_flow_harness = BaseGQLFlowHarness::new(base_gql_harness, runs_catalog).await;

        Self::run_related_startup_jobs(&base_gql_flow_harness.catalog_authorized).await;

        Self {
            base_gql_flow_harness,
        }
    }

    pub async fn with_overrides(overrides: FlowRunsHarnessOverrides) -> Self {
        Self::with_tenancy(TenancyConfig::SingleTenant, overrides).await
    }

    pub async fn with_tenancy(
        tenancy_config: TenancyConfig,
        overrides: FlowRunsHarnessOverrides,
    ) -> Self {
        // A fixed whole second: flow times are rounded to `awaiting_step`
        let fixed_time = Utc::now().duration_trunc(Duration::seconds(1)).unwrap();

        let base_gql_harness = BaseGQLDatasetHarness::builder()
            .tenancy_config(tenancy_config)
            .system_time_source_provider(SystemTimeSourceProvider::Stub(
                SystemTimeSourceStub::new_set(fixed_time),
            ))
            .outbox_provider(messaging_outbox::OutboxProvider::Immediate {
                force_immediate: true,
            })
            .build();

        let base_gql_flow_catalog =
            BaseGQLFlowHarness::make_base_gql_flow_catalog(base_gql_harness.catalog());

        let base_gql_flow_runs_catalog =
            Self::make_base_gql_flow_runs_catalog(&base_gql_flow_catalog, overrides);

        Self::new(base_gql_harness, base_gql_flow_runs_catalog).await
    }

    pub fn make_base_gql_flow_runs_catalog(
        base_catalog: &dill::Catalog,
        overrides: FlowRunsHarnessOverrides,
    ) -> dill::Catalog {
        let mut b = dill::CatalogBuilder::new_chained(base_catalog);

        let dataset_changes_mock = overrides.dataset_changes_mock.unwrap_or_default();

        b.add_value(dataset_changes_mock)
            .bind::<dyn DatasetIncrementQueryService, MockDatasetIncrementQueryService>()
            .add_value(MockDatasetUpdateKindResolver::new())
            .bind::<dyn DatasetUpdateKindResolver, MockDatasetUpdateKindResolver>()
            .add_value(MockRemoteDatasetUrlResolver::new())
            .bind::<dyn RemoteDatasetUrlResolver, MockRemoteDatasetUrlResolver>()
            .add_value(FlowAgentConfig {
                awaiting_step: Duration::seconds(1),
                mandatory_throttling_period: Duration::minutes(1),
                default_retry_policy_by_flow_type: HashMap::new(),
                task_system: FlowTaskSystem::Legacy,
            })
            .add_value(FlowAgentActivationConfig {
                batch_size: NonZeroUsize::new(20).unwrap(),
            })
            .add_value(FlowSystemEventAgentConfig::local_default())
            .add_value(WakeupListenerConfig::local_default())
            .add::<TaskSchedulerImpl>()
            .add::<InMemoryTaskEventStore>()
            .add::<InMemoryTaskQueueWakeupSource>()
            .add::<PollingIngestPlannerImpl>()
            .add::<TransformPlannerImpl>()
            .add::<FakeDependencyGraphIndexer>()
            .add::<DeleteDatasetUseCaseImpl>()
            .add::<OwnersSecretSets>()
            .add::<SyncEndpointResolverImpl>();

        b.add::<InMemoryWebhookSubscriptionEventStore>()
            .add::<InMemoryWebhookWatermarkRepository>()
            .add_value(WebhooksConfig::default());

        kamu_flow_system_services::register_dependencies(&mut b);
        kamu_webhooks_services::register_dependencies(&mut b);

        kamu_adapter_flow_dataset::register_dependencies(&mut b, Default::default());
        kamu_adapter_flow_webhook::register_dependencies(&mut b);

        b.add::<MessageDispatcherT<TaskProgressMessage>>();
        b.add::<MessageDispatcherT<FlowConfigurationUpdatedMessage>>();
        b.add::<MessageDispatcherT<FlowTriggerUpdatedMessage>>();
        b.add::<MessageDispatcherT<FlowProcessLifecycleMessage>>();
        b.add::<MessageDispatcherT<WebhookSubscriptionLifecycleMessage>>();
        b.add::<MessageDispatcherT<WebhookSubscriptionEventChangesMessage>>();

        b.build()
    }

    async fn run_related_startup_jobs(catalog: &dill::Catalog) {
        init_on_startup::run_startup_jobs_ex(
            catalog,
            init_on_startup::RunStartupJobsOptions {
                job_selector: Some(init_on_startup::JobSelector::AllOf(HashSet::from([
                    JOB_KAMU_TASKS_AGENT_RECOVERY,
                    JOB_KAMU_FLOW_AGENT_RECOVERY,
                ]))),
            },
        )
        .await
        .unwrap();
    }

    pub fn trigger_ingest_flow_mutation(&self, id: &odf::DatasetID) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerIngestFlow {
                                    __typename,
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            __typename
                                            flowId
                                            status
                                            outcome {
                                                ...on FlowSuccessResult {
                                                    message
                                                }
                                                ...on FlowAbortedResult {
                                                    message
                                                }
                                                ...on FlowFailedError {
                                                    reason {
                                                        ...on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                    }
                                               }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string()
            })),
        )
    }

    pub fn trigger_transform_flow_mutation(&self, id: &odf::DatasetID) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerTransformFlow {
                                    __typename,
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            __typename
                                            flowId
                                            status
                                            outcome {
                                                ...on FlowSuccessResult {
                                                    message
                                                }
                                                ...on FlowAbortedResult {
                                                    message
                                                }
                                                ...on FlowFailedError {
                                                    reason {
                                                        ...on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                        ...on TaskFailureReasonInputDatasetCompacted {
                                                            message
                                                            inputDataset {
                                                                id
                                                            }
                                                        }
                                                    }
                                               }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string()
            })),
        )
    }

    pub fn trigger_reset_flow_mutation(
        &self,
        id: &odf::DatasetID,
        mode: ResetFlowMode<'_>,
        old_head_hash: &odf::Multihash,
    ) -> GraphQLQueryRequest {
        self.trigger_reset_flow_mutation_with_input(
            id,
            &value!({
                "mode": mode.to_input_value(),
                "oldHeadHash": old_head_hash.to_string()
            }),
        )
    }

    /// Resets to the seed block when the input is null
    pub fn trigger_reset_flow_mutation_with_input(
        &self,
        id: &odf::DatasetID,
        reset_config_input: &async_graphql::Value,
    ) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!, $resetConfigInput: FlowConfigResetInput) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerResetFlow (
                                    resetConfigInput: $resetConfigInput
                                ) {
                                    __typename,
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            __typename
                                            flowId
                                            status
                                            outcome {
                                                ...on FlowSuccessResult {
                                                    message
                                                }
                                                ...on FlowAbortedResult {
                                                    message
                                                }
                                                ...on FlowFailedError {
                                                    reason {
                                                        ...on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                        ...on TaskFailureReasonInputDatasetCompacted {
                                                            message
                                                            inputDataset {
                                                                id
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string(),
                "resetConfigInput": (reset_config_input.clone())
            })),
        )
    }

    pub fn trigger_compaction_flow_mutation(&self, id: &odf::DatasetID) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerCompactionFlow {
                                    __typename,
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            __typename
                                            flowId
                                            status
                                            outcome {
                                                ...on FlowSuccessResult {
                                                    message
                                                }
                                                ...on FlowAbortedResult {
                                                    message
                                                }
                                                ...on FlowFailedError {
                                                    reason {
                                                        ...on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string()
            })),
        )
    }

    pub fn trigger_compaction_flow_mutation_with_config(
        &self,
        id: &odf::DatasetID,
        max_slice_records: u64,
        max_slice_size: u64,
    ) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!, $maxSliceRecords: Int!, $maxSliceSize: Int!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerCompactionFlow (
                                    compactionConfigInput: {
                                        maxSliceRecords: $maxSliceRecords,
                                        maxSliceSize: $maxSliceSize,
                                    }
                                ) {
                                    __typename,
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            __typename
                                            flowId
                                            status
                                            outcome {
                                                ...on FlowSuccessResult {
                                                    message
                                                }
                                                ...on FlowAbortedResult {
                                                    message
                                                }
                                                ...on FlowFailedError {
                                                    reason {
                                                        ...on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string(),
                "maxSliceRecords": max_slice_records,
                "maxSliceSize": max_slice_size
            })),
        )
    }

    /// `input` is the settings of the flow
    pub fn trigger_push_flow_mutation(
        &self,
        id: &odf::DatasetID,
        input: &async_graphql::Value,
    ) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!, $input: FlowConfigPushInput!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerPushFlow(pushConfigInput: $input) {
                                    __typename
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            flowId
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string(),
                "input": input.clone(),
            })),
        )
    }

    /// `input` is `null` or the settings of the flow
    pub fn trigger_verify_flow_mutation(
        &self,
        id: &odf::DatasetID,
        input: &async_graphql::Value,
    ) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!, $input: FlowConfigVerifyInput) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerVerifyFlow(verifyConfigInput: $input) {
                                    __typename
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            flowId
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string(),
                "input": input.clone(),
            })),
        )
    }

    pub fn trigger_reset_to_metadata_flow_mutation(
        &self,
        id: &odf::DatasetID,
    ) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                triggerResetToMetadataFlow {
                                    __typename,
                                    message
                                    ... on TriggerFlowSuccess {
                                        flow {
                                            __typename
                                            flowId
                                            status
                                            outcome {
                                                ...on FlowSuccessResult {
                                                    message
                                                }
                                                ...on FlowAbortedResult {
                                                    message
                                                }
                                                ...on FlowFailedError {
                                                    reason {
                                                        ...on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": id.to_string()
            })),
        )
    }

    pub async fn create_webhook_for_dataset_updates(
        &self,
        dataset_id: &odf::DatasetID,
        webhook_label: &str,
    ) -> WebhookSubscriptionID {
        let create_webhook_uc = self
            .catalog_authorized
            .get_one::<dyn CreateWebhookSubscriptionUseCase>()
            .unwrap();

        let result = create_webhook_uc
            .execute(
                Some(dataset_id.clone()),
                url::Url::parse(&format!("https://example.com/{webhook_label}")).unwrap(),
                vec![WebhookEventTypeCatalog::dataset_ref_updated()],
                WebhookSubscriptionLabel::try_new(webhook_label.to_string()).unwrap(),
            )
            .await
            .unwrap();

        result.subscription_id
    }

    pub async fn pause_webhook_subscription(&self, subscription_id: WebhookSubscriptionID) {
        let pause_webhook_uc = self
            .catalog_authorized
            .get_one::<dyn PauseWebhookSubscriptionUseCase>()
            .unwrap();

        let subscription_store = self
            .catalog_authorized
            .get_one::<dyn WebhookSubscriptionEventStore>()
            .unwrap();

        let mut subscription =
            WebhookSubscription::load(subscription_id, subscription_store.as_ref())
                .await
                .unwrap();

        pause_webhook_uc.execute(&mut subscription).await.unwrap();
    }

    pub async fn mimic_webhook_flow_success(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: WebhookSubscriptionID,
    ) {
        let flow_id = self.trigger_webhook_flow(dataset_id, subscription_id).await;

        self.mimic_flow_run_with_outcome(
            flow_id.to_string().as_str(),
            TaskOutcome::Success(TaskResult::empty()),
        )
        .await;
    }

    pub async fn mimic_webhook_flow_failure(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: WebhookSubscriptionID,
        task_error: TaskError,
    ) -> FlowID {
        let flow_id = self.trigger_webhook_flow(dataset_id, subscription_id).await;

        self.mimic_flow_run_with_outcome(
            flow_id.to_string().as_str(),
            TaskOutcome::Failed(task_error),
        )
        .await;

        flow_id
    }

    pub async fn trigger_webhook_flow(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: WebhookSubscriptionID,
    ) -> FlowID {
        let flow_binding = webhook_deliver_binding(
            subscription_id,
            &WebhookEventTypeCatalog::dataset_ref_updated(),
            Some(dataset_id),
        );

        self.run_flow_activated_by_upstream(&flow_binding, dataset_id, FlowID::new(1))
            .await
    }

    /// Runs a flow the way a successful upstream flow activates it
    pub async fn run_flow_activated_by_upstream(
        &self,
        flow_binding: &FlowBinding,
        upstream_dataset_id: &odf::DatasetID,
        upstream_flow_id: FlowID,
    ) -> FlowID {
        let flow_run_service = self
            .catalog_authorized
            .get_one::<dyn FlowRunService>()
            .unwrap();

        let flow_state = flow_run_service
            .run_flow_automatically(
                self.now(),
                flow_binding,
                vec![FlowActivationCause::ResourceUpdate(
                    FlowActivationCauseResourceUpdate {
                        activation_time: self.now(),
                        resource_type: DATASET_RESOURCE_TYPE.to_string(),
                        changes: ResourceChanges::NewData(ResourceDataChanges {
                            blocks_added: 1,
                            records_added: 10,
                            new_watermark: None,
                        }),
                        details: serde_json::to_value(DatasetResourceUpdateDetails {
                            dataset_id: upstream_dataset_id.clone(),
                            source: DatasetUpdateSource::UpstreamFlow {
                                flow_type: FLOW_TYPE_DATASET_INGEST.to_string(),
                                flow_id: upstream_flow_id,
                                maybe_flow_config_snapshot: None,
                            },
                            new_head: odf::Multihash::from_digest_sha3_256(b"new_head"),
                            old_head_maybe: Some(odf::Multihash::from_digest_sha3_256(b"old_head")),
                        })
                        .unwrap(),
                    },
                )],
                Some(FlowTriggerRule::Reactive(ReactiveRule::empty())),
                None,
            )
            .await
            .unwrap();

        flow_state.flow_id
    }

    /// Applies flow system events to projections, such as activation links
    pub async fn catchup_flow_system_events(&self) {
        self.catalog_authorized
            .get_one::<dyn FlowSystemEventAgent>()
            .unwrap()
            .catchup_remaining_events()
            .await
            .unwrap();
    }

    pub async fn delete_dataset(&self, dataset_handle: &odf::DatasetHandle) {
        let delete_dataset = self
            .catalog_authorized
            .get_one::<dyn DeleteDatasetUseCase>()
            .unwrap();

        let plan = delete_dataset
            .plan_delete(vec![dataset_handle.clone()], false)
            .await
            .unwrap()
            .into_executable_plan(false)
            .unwrap();
        delete_dataset.execute_plan(plan).await.unwrap();
    }

    /// Manually trigger a flow without a trigger configured
    pub async fn manually_trigger_flow(
        &self,
        dataset_id: &odf::DatasetID,
        flow_type: &str,
        task_outcome: TaskOutcome,
    ) -> FlowID {
        use kamu_adapter_flow_dataset as afs;
        use kamu_flow_system as fs;

        let flow_run_service = self
            .catalog_authorized
            .get_one::<dyn fs::FlowRunService>()
            .unwrap();

        let flow_binding = match flow_type {
            "INGEST" => afs::ingest_dataset_binding(dataset_id),
            "EXECUTE_TRANSFORM" => afs::transform_dataset_binding(dataset_id),
            _ => panic!("Unsupported flow type: {flow_type}"),
        };

        let account_id = self.logged_account_id();

        let current_time = self.now();
        let flow_state = flow_run_service
            .run_flow_manually(
                current_time,
                &flow_binding,
                account_id,
                None, // no forced configuration
            )
            .await
            .unwrap();

        self.mimic_flow_run_with_outcome(flow_state.flow_id.to_string().as_str(), task_outcome)
            .await;

        flow_state.flow_id
    }

    /// Current time from the catalog's clock, so stubbed-time harnesses stay
    /// deterministic
    pub fn now(&self) -> DateTime<Utc> {
        self.catalog_authorized
            .get_one::<dyn SystemTimeSource>()
            .unwrap()
            .now()
    }

    pub async fn mimic_flow_run_with_outcome(
        &self,
        flow_id: &str,
        task_outcome: TaskOutcome,
    ) -> TaskID {
        let schedule_time = self.now().duration_round(Duration::seconds(1)).unwrap();
        let flow_task_id = self.mimic_flow_scheduled(flow_id, schedule_time).await;
        let flow_task_metadata = TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

        let running_time = schedule_time.duration_round(Duration::seconds(1)).unwrap();
        self.mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
            .await;

        let complete_time = schedule_time.duration_round(Duration::seconds(1)).unwrap();
        self.mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            task_outcome,
        )
        .await;

        flow_task_id
    }

    pub async fn mimic_flow_scheduled(
        &self,
        flow_id: &str,
        schedule_time: DateTime<Utc>,
    ) -> TaskID {
        let flow_service_test_driver = self
            .catalog_authorized
            .get_one::<dyn FlowAgentTestDriver>()
            .unwrap();

        let flow_id = FlowID::new(flow_id.parse::<u64>().unwrap());
        flow_service_test_driver
            .mimic_flow_scheduled(&self.catalog_authorized, flow_id, schedule_time)
            .await
            .unwrap()
            .unwrap()
    }

    pub async fn mimic_flow_secondary_activation_cause(
        &self,
        flow_id: &str,
        activation_cause: FlowActivationCause,
    ) {
        let flow_event_store = self
            .catalog_authorized
            .get_one::<dyn FlowEventStore>()
            .unwrap();

        let mut flow = Flow::load(
            FlowID::new(flow_id.parse::<u64>().unwrap()),
            flow_event_store.as_ref(),
        )
        .await
        .unwrap();

        flow.add_activation_cause_if_unique(self.now(), activation_cause)
            .unwrap();
        flow.save(flow_event_store.as_ref()).await.unwrap();
    }

    pub async fn mimic_task_running(
        &self,
        task_id: TaskID,
        task_metadata: TaskMetadata,
        event_time: DateTime<Utc>,
    ) {
        let task_event_store = self
            .catalog_anonymous
            .get_one::<dyn TaskEventStore>()
            .unwrap();

        let mut task = Task::load(task_id, task_event_store.as_ref())
            .await
            .unwrap();
        task.run(event_time).unwrap();
        task.save(task_event_store.as_ref()).await.unwrap();

        let outbox = self.catalog_authorized.get_one::<dyn Outbox>().unwrap();
        outbox
            .post_message(
                MESSAGE_PRODUCER_KAMU_TASK_AGENT,
                TaskProgressMessage::running(event_time, task_id, task_metadata),
            )
            .await
            .unwrap();
    }

    pub async fn mimic_task_completed(
        &self,
        task_id: TaskID,
        task_metadata: TaskMetadata,
        event_time: DateTime<Utc>,
        task_outcome: TaskOutcome,
    ) {
        let task_event_store = self
            .catalog_anonymous
            .get_one::<dyn TaskEventStore>()
            .unwrap();

        let mut task = Task::load(task_id, task_event_store.as_ref())
            .await
            .unwrap();
        task.finish(event_time, task_outcome.clone()).unwrap();
        task.save(task_event_store.as_ref()).await.unwrap();

        let outbox = self.catalog_authorized.get_one::<dyn Outbox>().unwrap();
        outbox
            .post_message(
                MESSAGE_PRODUCER_KAMU_TASK_AGENT,
                TaskProgressMessage::finished(event_time, task_id, task_metadata, task_outcome),
            )
            .await
            .unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Secret sets that exist in the account of the default user, which owns the
/// test's datasets, and that only this user may use
#[dill::component]
#[dill::interface(dyn ConfigValueResolver)]
pub struct OwnersSecretSets {}

#[async_trait::async_trait]
impl ConfigValueResolver for OwnersSecretSets {
    async fn resolve_value_handle(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        value_ref: &odf::metadata::config::ValueRef,
        default_account_id: &odf::AccountID,
    ) -> Result<odf::metadata::config::ValueHandle, ResolveValueHandleError> {
        let name = value_ref.name.clone().unwrap();
        let is_owners_account =
            default_account_id == CurrentAccountSubject::new_test().account_id();
        if !is_owners_account || principal.name.as_str() != DEFAULT_ACCOUNT_NAME_STR {
            return Err(ConfigValueNotFoundError {
                description: format!("SecretSet '{name}'"),
            }
            .into());
        }
        let owner = odf::ResourceOwnerHandle::new_test(DEFAULT_ACCOUNT_NAME_STR);
        Ok(odf::metadata::config::ValueHandle {
            r#type: SecretSetResource::type_uri().clone(),
            id: owner.id,
            account: owner,
            name,
            path: value_ref.path.clone(),
        })
    }

    async fn get_value(
        &self,
        _principal: &odf::metadata::auth::PrincipalHandle,
        _value_handle: &odf::metadata::config::ValueHandle,
    ) -> Result<SecretString, GetConfigValueError> {
        unreachable!("A flow mutation reads no value")
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
