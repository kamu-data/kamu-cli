// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use async_graphql::value;
use kamu::MetadataQueryServiceImpl;
use kamu_accounts::CurrentAccountSubject;
use kamu_auth_rebac::{
    AccountPropertyName,
    AccountToDatasetRelation,
    RebacService,
    boolean_property_value,
};
use kamu_datasets::*;
use kamu_datasets_services::{DatasetOperationGuardImpl, TransformInputsAccessCheckerImpl};
use kamu_flow_system_inmem::*;
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use odf::metadata::testing::MetadataFactory;
use wakeup_listener::WakeupListenerMetrics;

use crate::utils::{
    BaseGQLDatasetHarness,
    GraphQLQueryRequest,
    PredefinedAccountOpts,
    authentication_catalogs_ext,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseGQLDatasetHarness, base_gql_harness)]
pub struct BaseGQLFlowHarness {
    base_gql_harness: BaseGQLDatasetHarness,
    catalog_no_subject: dill::Catalog,
    pub catalog_anonymous: dill::Catalog,
    pub catalog_authorized: dill::Catalog,
}

impl BaseGQLFlowHarness {
    pub async fn new(base_gql_harness: BaseGQLDatasetHarness, catalog: dill::Catalog) -> Self {
        let auth_catalogs =
            authentication_catalogs_ext(&catalog, None, PredefinedAccountOpts::default()).await;

        Self {
            base_gql_harness,
            catalog_no_subject: auth_catalogs.catalog_no_subject,
            catalog_anonymous: auth_catalogs.catalog_anonymous,
            catalog_authorized: auth_catalogs.catalog_authorized,
        }
    }

    pub fn catalog_for_subject(&self, subject: CurrentAccountSubject) -> dill::Catalog {
        let mut b = dill::CatalogBuilder::new_chained(&self.catalog_no_subject);
        subject.register(&mut b);
        b.build()
    }

    pub fn make_base_gql_flow_catalog(base_catalog: &dill::Catalog) -> dill::Catalog {
        let mut b = dill::CatalogBuilder::new_chained(base_catalog);

        b.add::<MetadataQueryServiceImpl>()
            .add::<DatasetOperationGuardImpl>()
            .add::<TransformInputsAccessCheckerImpl>()
            .add::<InMemoryFlowEventStore>()
            .add::<InMemoryFlowTriggerEventStore>()
            .add::<InMemoryFlowConfigurationEventStore>()
            .add::<InMemoryFlowSystemEventBridge>()
            .add::<InMemoryFlowActivationWakeupSource>()
            .add::<InMemoryWakeupHub>()
            .add::<WakeupListenerMetrics>()
            .add::<InMemoryFlowProcessState>()
            .add::<InMemoryFlowActivationLinkRepository>();

        b.build()
    }

    /// Why a flow that would read `foo` is refused to the maintainer of `bar`
    pub const UNREADABLE_FOO: &str =
        "Flow didn't meet preconditions: 'Some input dataset(s) are inaccessible: 'foo''";

    /// Root `foo` and `bar` transforming it, both private; returns the ID of `bar`
    pub async fn create_transform_of_foo(&self) -> odf::DatasetID {
        let alias = |name| odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked(name));
        self.create_root_dataset(alias("foo")).await;
        self.create_derived_dataset(alias("bar"), &[alias("foo")])
            .await
            .dataset_handle
            .id
    }

    /// Catalog of another account, a maintainer of the given dataset only
    pub async fn maintainer_catalog(&self, dataset_id: &odf::DatasetID) -> dill::Catalog {
        self.catalog_with_role(
            "maintainer",
            AccountToDatasetRelation::Maintainer,
            dataset_id,
        )
        .await
    }

    /// Catalog of another account, a reader of the given dataset only
    pub async fn reader_catalog(&self, dataset_id: &odf::DatasetID) -> dill::Catalog {
        self.catalog_with_role("reader", AccountToDatasetRelation::Reader, dataset_id)
            .await
    }

    /// Catalog of another account, an administrator
    pub async fn admin_catalog(&self) -> dill::Catalog {
        let subject = CurrentAccountSubject::new_test_with(&"admin");
        self.catalog_authorized
            .get_one::<dyn RebacService>()
            .unwrap()
            .set_account_property(
                subject.account_id(),
                AccountPropertyName::IsAdmin,
                &boolean_property_value(true),
            )
            .await
            .unwrap();
        self.catalog_for_subject(subject)
    }

    async fn catalog_with_role(
        &self,
        account_name: &str,
        relation: AccountToDatasetRelation,
        dataset_id: &odf::DatasetID,
    ) -> dill::Catalog {
        let subject = CurrentAccountSubject::new_test_with(&account_name);
        self.catalog_authorized
            .get_one::<dyn RebacService>()
            .unwrap()
            .set_account_dataset_relation(subject.account_id(), relation, dataset_id)
            .await
            .unwrap();
        self.catalog_for_subject(subject)
    }

    pub fn logged_account_id(&self) -> odf::AccountID {
        self.logged_account_from_catalog(&self.catalog_authorized)
            .did
    }

    pub async fn create_root_dataset(
        &self,
        dataset_alias: odf::DatasetAlias,
    ) -> CreateDatasetResult {
        let create_dataset_from_snapshot = self
            .catalog_authorized
            .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
            .unwrap();

        create_dataset_from_snapshot
            .execute(
                MetadataFactory::dataset_snapshot()
                    .kind(odf::DatasetKind::Root)
                    .name(dataset_alias)
                    .push_event(MetadataFactory::set_polling_source().build())
                    .build(),
                Default::default(),
            )
            .await
            .unwrap()
    }

    pub async fn create_root_dataset_no_source(
        &self,
        dataset_alias: odf::DatasetAlias,
    ) -> CreateDatasetResult {
        let create_dataset_from_snapshot = self
            .catalog_authorized
            .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
            .unwrap();

        create_dataset_from_snapshot
            .execute(
                MetadataFactory::dataset_snapshot()
                    .kind(odf::DatasetKind::Root)
                    .name(dataset_alias)
                    .build(),
                Default::default(),
            )
            .await
            .unwrap()
    }

    pub async fn create_derived_dataset(
        &self,
        dataset_alias: odf::DatasetAlias,
        inputs: &[odf::DatasetAlias],
    ) -> CreateDatasetResult {
        let create_dataset_from_snapshot = self
            .catalog_authorized
            .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
            .unwrap();

        create_dataset_from_snapshot
            .execute(
                MetadataFactory::dataset_snapshot()
                    .name(dataset_alias)
                    .kind(odf::DatasetKind::Derivative)
                    .push_event(
                        MetadataFactory::set_transform()
                            .inputs_from_refs(inputs)
                            .build(),
                    )
                    .build(),
                Default::default(),
            )
            .await
            .unwrap()
    }

    pub async fn create_derived_dataset_no_transform(
        &self,
        dataset_alias: odf::DatasetAlias,
    ) -> CreateDatasetResult {
        let create_dataset_from_snapshot = self
            .catalog_authorized
            .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
            .unwrap();

        create_dataset_from_snapshot
            .execute(
                MetadataFactory::dataset_snapshot()
                    .name(dataset_alias)
                    .kind(odf::DatasetKind::Derivative)
                    .build(),
                Default::default(),
            )
            .await
            .unwrap()
    }

    pub fn set_time_delta_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        flow_type: &str,
        time_delta: (u64, &str),
        stop_policy: Option<async_graphql::Value>,
    ) -> GraphQLQueryRequest {
        let stop_policy = stop_policy.unwrap_or_else(|| {
            value!(
                {
                    "afterConsecutiveFailures": {
                        "maxFailures": 1_i32
                    }
                }
            )
        });

        let mutation_code = r#"
            mutation(
                $datasetId: DatasetID!,
                $flowType: String!,
                $timeDelta: TimeDeltaInput!,
                $stopPolicy: FlowTriggerStopPolicyInput!
            ) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                setTrigger (
                                    datasetFlowType: $flowType,
                                    triggerRuleInput: {
                                        schedule: {
                                            timeDelta: $timeDelta
                                        }
                                    }
                                    triggerStopPolicyInput: $stopPolicy
                                ) {
                                    __typename,
                                    message
                                    ... on SetFlowTriggerSuccess {
                                        trigger {
                                            __typename
                                            paused
                                            schedule {
                                                __typename
                                                ... on TimeDelta {
                                                    every
                                                    unit
                                                }
                                            }
                                            reactive {
                                                __typename
                                            }
                                            stopPolicy {
                                                __typename
                                                ... on FlowTriggerStopPolicyAfterConsecutiveFailures {
                                                    maxFailures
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
            "#;

        let mut vars = value!({
            "datasetId": dataset_id.to_string(),
            "flowType": flow_type.to_string(),
            "timeDelta": {
                "every": i32::try_from(time_delta.0).unwrap(),
                "unit": time_delta.1,
            },
        });

        use async_graphql::*;
        if let Value::Object(ref mut map) = vars {
            map.insert(Name::new("stopPolicy"), stop_policy);
        }

        GraphQLQueryRequest::new(mutation_code, Variables::from_value(vars))
    }

    pub fn set_cron_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        flow_type: &str,
        cron_expression: &str,
        stop_policy: Option<async_graphql::Value>,
    ) -> GraphQLQueryRequest {
        let stop_policy = stop_policy.unwrap_or_else(|| {
            value!(
                {
                    "afterConsecutiveFailures": {
                        "maxFailures": 1_i32
                    }
                }
            )
        });

        let mutation_code = r#"
            mutation(
                $datasetId: DatasetID!,
                $flowType: String!,
                $cronExpression: String!,
                $stopPolicy: FlowTriggerStopPolicyInput!
            ) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                setTrigger (
                                    datasetFlowType: $flowType,
                                    triggerRuleInput: {
                                        schedule: {
                                            cron5ComponentExpression: $cronExpression
                                        }
                                    }
                                    triggerStopPolicyInput: $stopPolicy
                                ) {
                                    __typename,
                                    message
                                    ... on SetFlowTriggerSuccess {
                                        trigger {
                                            __typename,
                                            paused
                                            schedule {
                                                __typename
                                                ... on Cron5ComponentExpression {
                                                    cron5ComponentExpression
                                                }
                                            }
                                            reactive {
                                                __typename
                                            }
                                            stopPolicy {
                                                __typename
                                                ... on FlowTriggerStopPolicyAfterConsecutiveFailures {
                                                    maxFailures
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
            "#;

        let mut vars = value!({
            "datasetId": dataset_id.to_string(),
            "flowType": flow_type.to_string(),
            "cronExpression": cron_expression,
        });

        use async_graphql::*;
        if let Value::Object(ref mut map) = vars {
            map.insert(Name::new("stopPolicy"), stop_policy);
        }

        GraphQLQueryRequest::new(mutation_code, Variables::from_value(vars))
    }

    pub fn set_reactive_trigger_buffering(
        &self,
        dataset_id: &odf::DatasetID,
        flow_type: &str,
        min_records_to_await: u64,
        max_batching_interval: (u32, &str),
        recover_from_breaking_changes: bool,
    ) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation(
                $datasetId: DatasetID!,
                $flowType: String!,
                $minRecordsToAwait: Int!,
                $maxBatchingIntervalEvery: Int!,
                $maxBatchingIntervalUnit: String!,
                $forBreakingChange: String!
            ) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                setTrigger (
                                    datasetFlowType: $flowType,
                                    triggerRuleInput: {
                                        reactive: {
                                            forNewData: {
                                                buffering: {
                                                    minRecordsToAwait: $minRecordsToAwait,
                                                    maxBatchingInterval: {
                                                        every: $maxBatchingIntervalEvery,
                                                        unit: $maxBatchingIntervalUnit
                                                    }
                                                }
                                            },
                                            forBreakingChange: $forBreakingChange
                                        }
                                    },
                                    triggerStopPolicyInput: {
                                        never: { dummy: true }
                                    }
                                ) {
                                    __typename,
                                    message
                                    ... on SetFlowTriggerSuccess {
                                        __typename,
                                        message
                                        ... on SetFlowTriggerSuccess {
                                            trigger {
                                                __typename
                                                paused
                                                schedule {
                                                    __typename
                                                }
                                                reactive {
                                                    __typename
                                                    forNewData {
                                                        __typename
                                                        ... on FlowTriggerBatchingRuleBuffering {
                                                            minRecordsToAwait
                                                            maxBatchingInterval {
                                                                every
                                                                unit
                                                            }
                                                        }
                                                    }
                                                    forBreakingChange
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
            "#;

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowType": flow_type,
                "minRecordsToAwait": min_records_to_await,
                "maxBatchingIntervalEvery": max_batching_interval.0,
                "maxBatchingIntervalUnit": max_batching_interval.1,
                "forBreakingChange": if recover_from_breaking_changes { "RECOVER" } else { "NO_ACTION" },
            })),
        )
    }

    pub fn set_reactive_trigger_immediate(
        &self,
        dataset_id: &odf::DatasetID,
        flow_type: &str,
        recover_from_breaking_changes: bool,
    ) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation($datasetId: DatasetID!, $flowType: String!, $forBreakingChange: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                setTrigger (
                                    datasetFlowType: $flowType,
                                    triggerRuleInput: {
                                        reactive: {
                                            forNewData: {
                                                immediate: { dummy: false }
                                            },
                                            forBreakingChange: $forBreakingChange
                                        }
                                    },
                                    triggerStopPolicyInput: {
                                        never: { dummy: true }
                                    }
                                ) {
                                    __typename,
                                    message
                                    ... on SetFlowTriggerSuccess {
                                        __typename,
                                        message
                                        ... on SetFlowTriggerSuccess {
                                            trigger {
                                                __typename
                                                paused
                                                schedule {
                                                    __typename
                                                }
                                                reactive {
                                                    __typename
                                                    forNewData {
                                                        __typename
                                                    }
                                                    forBreakingChange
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
            "#;

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowType": flow_type,
                "forBreakingChange": if recover_from_breaking_changes { "RECOVER" } else { "NO_ACTION" },
            })),
        )
    }

    pub fn pause_flow_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        flow_type: &str,
    ) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation($datasetId: DatasetID!, $flowType: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                pauseFlow (
                                    datasetFlowType: $flowType
                                )
                            }
                        }
                    }
                }
            }
            "#;

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowType": flow_type,
            })),
        )
    }

    pub fn resume_flow_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        flow_type: &str,
    ) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation($datasetId: DatasetID!, $flowType: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                resumeFlow (
                                    datasetFlowType: $flowType
                                )
                            }
                        }
                    }
                }
            }
            "#;

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowType": flow_type,
            })),
        )
    }

    pub fn pause_all_flow_triggers(&self, dataset_id: &odf::DatasetID) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation($datasetId: DatasetID!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                pauseFlows
                            }
                        }
                    }
                }
            }
            "#;

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
            })),
        )
    }

    pub fn resume_all_flow_triggers(&self, dataset_id: &odf::DatasetID) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation($datasetId: DatasetID!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            triggers {
                                resumeFlows
                            }
                        }
                    }
                }
            }
            "#;

        GraphQLQueryRequest::new(
            mutation_code,
            async_graphql::Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
            })),
        )
    }

    pub fn set_ingest_config(
        &self,
        dataset_id: &odf::DatasetID,
        fetch_uncacheable: bool,
        fetch_next_iteration: bool,
        retry_policy: Option<async_graphql::Value>,
    ) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation(
                $datasetId: DatasetID!,
                $fetchUncacheable: Boolean!,
                $fetchNextIteration: Boolean!,
                $retryPolicy: FlowRetryPolicyInput
            ) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            configs {
                                setIngestConfig (
                                    ingestConfigInput : {
                                        fetchUncacheable: $fetchUncacheable,
                                        fetchNextIteration: $fetchNextIteration
                                    },
                                    retryPolicyInput: $retryPolicy
                                ) {
                                    __typename,
                                    message
                                    ... on SetFlowConfigSuccess {
                                        config {
                                            __typename
                                            rule {
                                                __typename
                                                ... on FlowConfigRuleIngest {
                                                    fetchUncacheable
                                                    fetchNextIteration
                                                }
                                            }
                                            retryPolicy {
                                                __typename
                                                maxAttempts
                                                minDelay {
                                                    every
                                                    unit
                                                }
                                                backoffType
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#;

        let mut vars = value!({
            "datasetId": dataset_id.to_string(),
            "fetchUncacheable": fetch_uncacheable,
            "fetchNextIteration": fetch_next_iteration,
        });

        use async_graphql::*;
        if let Some(retry_policy) = retry_policy
            && let Value::Object(ref mut map) = vars
        {
            map.insert(Name::new("retryPolicy"), retry_policy);
        }

        GraphQLQueryRequest::new(mutation_code, async_graphql::Variables::from_value(vars))
    }

    pub fn set_compaction_config(
        &self,
        dataset_id: &odf::DatasetID,
        max_slice_size: u64,
        max_slice_records: u64,
        retry_policy: Option<async_graphql::Value>,
    ) -> GraphQLQueryRequest {
        let mutation_code = r#"
            mutation(
                $datasetId: DatasetID!, $maxSliceSize: Int!, $maxSliceRecords: Int!, $retryPolicy: FlowRetryPolicyInput
            ) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            configs {
                                setCompactionConfig (
                                    compactionConfigInput: {
                                        maxSliceSize: $maxSliceSize,
                                        maxSliceRecords: $maxSliceRecords,
                                    }
                                    retryPolicyInput: $retryPolicy
                                ) {
                                    __typename,
                                    message
                                    ... on SetFlowConfigSuccess {
                                        __typename,
                                        message
                                        ... on SetFlowConfigSuccess {
                                            config {
                                                __typename
                                                rule {
                                                    __typename
                                                    ... on FlowConfigRuleCompaction {
                                                        maxSliceSize
                                                        maxSliceRecords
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
            "#;

        let mut vars = value!({
            "datasetId": dataset_id.to_string(),
            "maxSliceSize": max_slice_size,
            "maxSliceRecords": max_slice_records,
        });

        use async_graphql::*;
        if let Some(retry_policy) = retry_policy
            && let Value::Object(ref mut map) = vars
        {
            map.insert(Name::new("retryPolicy"), retry_policy);
        }

        GraphQLQueryRequest::new(mutation_code, async_graphql::Variables::from_value(vars))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
