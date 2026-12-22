// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use background_agent_host::{BackgroundAgent, CancellationToken};
use chrono::{DateTime, TimeDelta, Utc};
use database_common::testing::in_committed_transaction;
use dill::{AllOf, CatalogBuilder};
use event_sourcing::EventStore;
use kamu_accounts::{AccountHandle, Principal, RequestOrigin};
use kamu_accounts_services::AccountServiceImpl;
use kamu_auth_rebac::{AccountPropertyName, RebacService};
use kamu_auth_rebac_inmem::InMemoryRebacRepository;
use kamu_auth_rebac_services::{
    DefaultAccountProperties,
    DefaultDatasetProperties,
    RebacServiceImpl,
};
use kamu_configuration::SecretSetResource;
use kamu_configuration_services::testing::BaseConfigurationServiceHarness;
use kamu_datasets::{
    ClassifyByAllowanceDatasetPermissionError,
    DatasetEntry,
    DatasetEntryService,
    DatasetPermission,
    DatasetPermissionChecker,
    DatasetPermissionError,
    MockDatasetPermissionChecker,
    SecretsEncryptionConfig,
};
use kamu_datasets_services::testing::FakeDatasetEntryService;
use kamu_resources::{
    ApplyResourceAccountSource,
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePlanningDecision,
    ApplyResourceRejection,
    ApplyResourceUseCase,
    ApplyResourceUseCaseError,
    DeclarativeResourceState,
    ResourceConditionUpdateError,
    ResourceConditionsPatch,
    ResourceID,
    ResourceLifecycleService,
    ResourceOperationError,
    ResourceOperationGuard,
    ResourceOperationRequest,
    ResourcePhase,
};
use kamu_resources_services::request_creation_provenance;
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    BaseResourceServiceHarnessOpts,
};
use kamu_task_system::{
    KamuTaskKind,
    SyncAddressConfig,
    TaskErrorPayload,
    TaskExecutionIdentityMode,
    TaskKind,
    TaskLifecycleConditions,
    TaskPayload,
    TaskQueueEntry,
    TaskQueueRepository,
    TaskResource,
    TaskResourceSpecInput,
    TaskResourceState,
    TaskWorkerDescriptor,
    TaskWorkersConfig,
    WorkerId,
};
use kamu_task_system_inmem::{
    InMemoryTaskQueueRepository,
    InMemoryTaskQueueState,
    InMemoryTaskWorkerWakeupSource,
};
use serde::de::DeserializeOwned;
use time_source::{FakeSystemTimeSource, SystemTimeSource};

use crate::testing::{FakeTaskWorkerDescriptor, TaskQueueScript};
use crate::{
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskExecutionParentCatalog,
    TaskQueueService,
    TaskWorker,
    TaskWorkerMetrics,
    register_task_resource_dependencies,
    register_worker_runtime_dependencies,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct BaseTaskServiceHarnessOpts {
    /// Registers the `TaskQueueRepository`, over `InMemoryTaskQueueState`
    pub register_task_queue: fn(&mut CatalogBuilder),
    /// Kinds admitted without a worker to run them
    pub served_task_kinds: Vec<&'static str>,
    /// Registers the workers of other kinds with their agents, which the test
    /// runs itself
    pub register_workers: Option<fn(&mut CatalogBuilder)>,
    pub workers_config: TaskWorkersConfig,
    /// Registers what the harness does not know of. The outbox delivers
    /// messages to the consumers registered here, not to those of a chained
    /// catalog
    pub register_additional_dependencies: Option<fn(&mut CatalogBuilder)>,
    /// See `BaseResourceServiceHarnessOpts::fake_time`
    pub fake_time: bool,
    /// See `BaseResourceServiceHarnessOpts::transactional`
    pub transactional: bool,
}

impl Default for BaseTaskServiceHarnessOpts {
    fn default() -> Self {
        Self {
            register_task_queue: |b| {
                b.add::<InMemoryTaskQueueRepository>();
            },
            served_task_kinds: Vec::new(),
            register_workers: None,
            workers_config: TaskWorkersConfig::default(),
            register_additional_dependencies: None,
            fake_time: false,
            transactional: false,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type Grants = Arc<Mutex<HashMap<(odf::AccountName, odf::DatasetID), DatasetPermission>>>;

/// The `Task` resource type over in-memory accounts and datasets. Dataset
/// permissions come from [`Self::grant`]: an owner holds every permission, and
/// a higher permission implies the lower ones.
#[oop::extend(BaseResourceServiceHarness, base)]
pub struct BaseTaskServiceHarness {
    base: BaseResourceServiceHarness,
    catalog: dill::Catalog,
    grants: Grants,
}

impl BaseTaskServiceHarness {
    pub const ADMIN: &str = "admin";

    /// With [`Self::ADMIN`] registered as an administrator, and no kind served
    pub async fn new() -> Self {
        Self::new_with_opts(BaseTaskServiceHarnessOpts::default()).await
    }

    pub async fn new_with_opts(opts: BaseTaskServiceHarnessOpts) -> Self {
        let grants = Grants::default();
        let permission_checker = Self::permission_checker(grants.clone());

        let resource_opts = BaseResourceServiceHarnessOpts {
            transactional: opts.transactional,
            fake_time: opts.fake_time,
            ..BaseResourceServiceHarnessOpts::default()
        };
        let base = BaseResourceServiceHarness::new_with_opts_and_additional_dependencies(
            resource_opts,
            |b| {
                b.add::<FakeDatasetEntryService>();
                b.add_value(permission_checker)
                    .bind::<dyn DatasetPermissionChecker, MockDatasetPermissionChecker>();
                b.add::<AccountServiceImpl>();
                b.add::<RebacServiceImpl>()
                    .add::<InMemoryRebacRepository>()
                    .add_value(DefaultAccountProperties::default())
                    .add_value(DefaultDatasetProperties::default());

                b.add::<InMemoryTaskQueueState>();
                (opts.register_task_queue)(b);
                b.add::<InMemoryTaskWorkerWakeupSource>();
                b.add_value(opts.workers_config);
                register_worker_runtime_dependencies(b);
                for task_kind in opts.served_task_kinds {
                    b.add_value(FakeTaskWorkerDescriptor::new(task_kind))
                        .bind::<dyn TaskWorkerDescriptor, FakeTaskWorkerDescriptor>();
                }

                if let Some(register_workers) = opts.register_workers {
                    register_workers(b);
                }

                kamu_configuration_inmem::register_dependencies(b);
                kamu_configuration_services::register_dependencies(b);
                b.add_value(SecretsEncryptionConfig::sample());
                b.add_value(SyncAddressConfig::default());
                register_task_resource_dependencies(b);

                if let Some(register_additional) = opts.register_additional_dependencies {
                    register_additional(b);
                }
            },
        );
        // As in production, the agents are first resolved from the background catalog, a
        // sibling of the catalogs their executions run in
        let catalog = CatalogBuilder::new_chained(base.catalog())
            .add_value(Principal::Node)
            .add_value(TaskExecutionParentCatalog::new(base.catalog().clone()))
            .build();
        let _: Vec<Arc<dyn BackgroundAgent>> = catalog.get::<AllOf<_>>().unwrap();

        let harness = Self {
            base,
            catalog,
            grants,
        };
        harness.make_admin(Self::ADMIN).await;
        harness
    }

    pub fn catalog(&self) -> &dill::Catalog {
        &self.catalog
    }

    fn permission_checker(grants: Grants) -> MockDatasetPermissionChecker {
        let mut checker = MockDatasetPermissionChecker::new();
        checker.expect_classify_dataset_handles_by_allowance().returning({
            let grants = grants.clone();
            move |principal, handles, permission| {
                Ok(MockDatasetPermissionChecker::classify_handles(
                    handles,
                    |handle| {
                        (!Self::is_allowed(&grants, principal, &handle.id, permission)).then(|| {
                            ClassifyByAllowanceDatasetPermissionError::not_enough_permissions(
                                handle.as_local_ref(),
                                permission,
                            )
                        })
                    },
                ))
            }
        });
        checker
            .expect_check_permission()
            .returning(move |principal, dataset_id, permission| {
                if Self::is_allowed(&grants, principal, dataset_id, permission) {
                    Ok(())
                } else {
                    Err(DatasetPermissionError::Access(
                        odf::AccessError::Unauthorized("not granted".into()),
                    ))
                }
            });
        checker
    }

    fn is_allowed(
        grants: &Grants,
        principal: &Principal,
        dataset_id: &odf::DatasetID,
        permission: DatasetPermission,
    ) -> bool {
        match principal {
            Principal::Node => true,
            Principal::Anonymous => false,
            Principal::User(account) if account.name == Self::ADMIN => true,
            Principal::User(account) => grants
                .lock()
                .unwrap()
                .get(&(account.name.clone(), dataset_id.clone()))
                .is_some_and(|granted| Self::rank(*granted) >= Self::rank(permission)),
        }
    }

    fn rank(permission: DatasetPermission) -> u8 {
        match permission {
            DatasetPermission::Read => 1,
            DatasetPermission::Write => 2,
            DatasetPermission::Maintain => 3,
            DatasetPermission::Own => 4,
        }
    }

    fn account_handle(account_name: &str) -> AccountHandle {
        AccountHandle::new_user_seeded(account_name)
    }

    pub fn principal(account_name: &str) -> odf::metadata::auth::PrincipalHandle {
        Principal::User(Self::account_handle(account_name))
            .handle()
            .unwrap()
    }

    pub async fn make_admin(&self, account_name: &str) {
        self.set_admin(account_name, true).await;
    }

    pub async fn revoke_admin(&self, account_name: &str) {
        self.set_admin(account_name, false).await;
    }

    async fn set_admin(&self, account_name: &str, is_admin: bool) {
        self.ensure_test_account(account_name).await;
        let (name, value) = AccountPropertyName::is_admin(is_admin);
        self.catalog
            .get_one::<dyn RebacService>()
            .unwrap()
            .set_account_property(&Self::account_handle(account_name).did, name, &value)
            .await
            .unwrap();
    }

    /// A `SecretSet` of `owner` with the given plaintext values
    pub async fn add_secret_set(
        &self,
        owner: &str,
        name: &str,
        secrets: impl IntoIterator<Item = (&str, &str)>,
    ) -> ResourceID {
        let account = self.ensure_test_account(owner).await;
        let spec = BaseConfigurationServiceHarness::secret_set_spec(secrets);
        let use_case: Arc<dyn ApplyResourceUseCase<SecretSetResource>> =
            self.catalog.get_one().unwrap();
        use_case
            .apply(BaseResourceServiceHarness::make_apply_params(
                account,
                Some(name),
                spec,
            ))
            .await
            .unwrap()
            .expect_applied()
            .id
    }

    /// A root dataset of `owner`, who holds every permission on it
    pub async fn add_dataset(&self, owner: &str, name: &str) -> odf::DatasetHandle {
        self.ensure_test_account(owner).await;
        let owner_handle = Self::account_handle(owner);
        let id = odf::DatasetID::new_seeded_ed25519(format!("{owner}/{name}").as_bytes());
        self.put_dataset_entry(&id, &owner_handle, name);
        self.grants
            .lock()
            .unwrap()
            .insert((owner_handle.name, id.clone()), DatasetPermission::Own);
        self.dataset_handle(&id).await
    }

    pub async fn rename_dataset(
        &self,
        dataset: &odf::DatasetHandle,
        new_name: &str,
    ) -> odf::DatasetHandle {
        let owner = Self::account_handle(dataset.account.name.as_str());
        self.put_dataset_entry(&dataset.did, &owner, new_name);
        self.dataset_handle(&dataset.did).await
    }

    fn put_dataset_entry(&self, id: &odf::DatasetID, owner: &AccountHandle, name: &str) {
        self.catalog
            .get_one::<FakeDatasetEntryService>()
            .unwrap()
            .add_entry(DatasetEntry::new(
                odf::DatasetHandle::new_with_seeded_id(
                    owner.clone(),
                    id.clone(),
                    odf::DatasetName::new_unchecked(name),
                    odf::DatasetKind::Root,
                ),
                Utc::now(),
            ));
    }

    async fn dataset_handle(&self, id: &odf::DatasetID) -> odf::DatasetHandle {
        let dataset_ref = odf::metadata::datasets::DatasetRef {
            did: Some(id.clone()),
            ..Default::default()
        };
        self.catalog
            .get_one::<dyn DatasetEntryService>()
            .unwrap()
            .resolve_dataset_handle(&dataset_ref, None)
            .await
            .unwrap()
            .unwrap()
    }

    pub fn grant(
        &self,
        account_name: &str,
        dataset: &odf::DatasetHandle,
        permission: DatasetPermission,
    ) {
        self.grants.lock().unwrap().insert(
            (
                odf::AccountName::new_unchecked(account_name),
                dataset.did.clone(),
            ),
            permission,
        );
    }

    pub fn revoke(&self, account_name: &str, dataset_id: &odf::DatasetID) {
        self.grants.lock().unwrap().remove(&(
            odf::AccountName::new_unchecked(account_name),
            dataset_id.clone(),
        ));
    }

    /// Params of an apply by `actor`: in `account` as the manifest names it, or
    /// without an account, which puts the task in the actor's own unless the
    /// type places it elsewhere
    pub async fn apply_params(
        &self,
        actor: &str,
        account: Option<&str>,
        name: Option<&str>,
        spec: serde_json::Value,
    ) -> ApplyResourceParams<TaskResource> {
        let spec: TaskResourceSpecInput = serde_json::from_value(spec).unwrap();
        let account_handle = self.ensure_test_account(account.unwrap_or(actor)).await;
        let mut params = BaseResourceServiceHarness::make_apply_params::<TaskResource>(
            account_handle,
            name,
            spec,
        );
        if account.is_none() {
            params.account_source = ApplyResourceAccountSource::PrincipalDefault;
        }
        params.provenance = request_creation_provenance(
            &Principal::User(Self::account_handle(actor)),
            &RequestOrigin::Cli,
        )
        .unwrap();
        params
    }

    pub fn apply_use_case(&self) -> Arc<dyn ApplyResourceUseCase<TaskResource>> {
        self.catalog.get_one().unwrap()
    }

    pub async fn apply_task(
        &self,
        actor: &str,
        account: Option<&str>,
        name: Option<&str>,
        spec: serde_json::Value,
    ) -> Result<
        ApplyResourceApplicationDecision<TaskResource>,
        ApplyResourceUseCaseError<TaskResource>,
    > {
        let params = self.apply_params(actor, account, name, spec).await;
        self.apply_use_case().apply(params).await
    }

    pub async fn plan_task(
        &self,
        actor: &str,
        account: Option<&str>,
        name: Option<&str>,
        spec: serde_json::Value,
    ) -> Result<ApplyResourcePlanningDecision<TaskResource>, ApplyResourceUseCaseError<TaskResource>>
    {
        let params = self.apply_params(actor, account, name, spec).await;
        self.apply_use_case().plan(params).await
    }

    /// Applies `spec` as an administrator and returns the stored task
    pub async fn apply_task_as_admin(&self, spec: serde_json::Value) -> TaskResourceState {
        self.apply_task(Self::ADMIN, None, None, spec)
            .await
            .unwrap()
            .expect_applied()
            .state
    }

    /// Applies `spec` in the account of `owner` as the node, the way the flow
    /// system does, and returns the stored task
    pub async fn apply_task_as_node(
        &self,
        owner: &str,
        spec: serde_json::Value,
    ) -> TaskResourceState {
        let mut params = self.apply_params(owner, Some(owner), None, spec).await;
        params.provenance = request_creation_provenance(
            &Principal::Node,
            &RequestOrigin::Internal {
                producer: "test".to_string(),
                detail: None,
            },
        )
        .unwrap();
        self.apply_use_case()
            .apply(params)
            .await
            .unwrap()
            .expect_applied()
            .state
    }

    /// A `WebhookDelivery` spec for a subscription of `dataset`, `owner/name`
    pub fn webhook_delivery_spec(dataset: &str, subscription: Uuid) -> serde_json::Value {
        serde_json::json!({
            "kind": KamuTaskKind::WebhookDelivery.uri(),
            "target": format!("Dataset:{dataset}"),
            "subscription": subscription,
            "eventType": "DATASET.REF.UPDATED",
            "payload": {"key": "value"},
        })
    }

    /// A `Probe` spec with the given fields
    pub fn probe_spec(fields: serde_json::Value) -> serde_json::Value {
        let mut spec = fields;
        spec["kind"] = KamuTaskKind::Probe.uri().into();
        spec
    }

    /// A `SyncFrom` spec of `target` from `url`, with credentials when given
    pub fn sync_from_spec(
        target: impl Into<serde_json::Value>,
        url: &str,
        maybe_auth: Option<serde_json::Value>,
    ) -> serde_json::Value {
        Self::sync_spec("SyncFrom", "source", &target.into(), url, maybe_auth)
    }

    /// A `SyncTo` spec of `target` to `url`, with credentials when given
    pub fn sync_to_spec(
        target: impl Into<serde_json::Value>,
        url: &str,
        maybe_auth: Option<serde_json::Value>,
    ) -> serde_json::Value {
        Self::sync_spec("SyncTo", "destination", &target.into(), url, maybe_auth)
    }

    fn sync_spec(
        kind: &str,
        endpoint_field: &str,
        target: &serde_json::Value,
        url: &str,
        maybe_auth: Option<serde_json::Value>,
    ) -> serde_json::Value {
        let mut endpoint = serde_json::json!({"url": url});
        if let Some(auth) = maybe_auth {
            endpoint["auth"] = auth;
        }
        let mut spec = serde_json::json!({"kind": kind, "target": target});
        spec[endpoint_field] = endpoint;
        spec
    }

    /// Applies the task's manifest again with a label, which changes its
    /// generation and nothing else
    pub async fn relabel_probe(&self, task: &TaskResourceState) {
        let mut params = self
            .apply_params(
                Self::ADMIN,
                Some(Self::ADMIN),
                Some(task.headers().name.as_str()),
                serde_json::to_value(task.spec()).unwrap(),
            )
            .await;
        params
            .headers
            .labels
            .as_mut()
            .unwrap()
            .entries
            .insert("env".parse().unwrap(), serde_json::json!("prod").into());
        self.apply_use_case()
            .apply(params)
            .await
            .unwrap()
            .expect_applied();
    }

    pub async fn task(&self, id: &ResourceID) -> TaskResourceState {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            let event_store = catalog
                .get_one::<dyn EventStore<TaskResourceState>>()
                .unwrap();
            TaskResource::load(&id, event_store.as_ref())
                .await
                .unwrap()
                .as_ref()
                .clone()
        })
        .await
    }

    pub fn lifecycle(task: &TaskResourceState) -> TaskLifecycleConditions {
        TaskLifecycleConditions::read(&task.status().conditions).unwrap()
    }

    pub async fn assert_cancelled(&self, id: &ResourceID) {
        let task = self.task(id).await;
        assert_eq!(task.status().phase, ResourcePhase::Deleted);
        let lifecycle = Self::lifecycle(&task);
        assert_eq!(lifecycle.status, odf::metadata::tasks::TaskStatus::Finished);
        assert_eq!(
            lifecycle.outcome,
            Some(odf::metadata::tasks::TaskOutcome::Cancelled(
                odf::metadata::tasks::TaskOutcomeCancelled {}
            ))
        );
        assert!(lifecycle.timing.finished_at.is_some());
        assert_eq!(
            lifecycle.timing.cancellation_requested_at,
            task.headers().deletion_requested_at
        );
    }

    pub async fn request_deletion(&self, id: &ResourceID) {
        let id = *id;
        in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn ResourceLifecycleService<TaskResource>>()
                .unwrap()
                .request_deletion(&[id])
                .await
                .unwrap();
        })
        .await;
    }

    /// Another transaction requests the deletion between the read and the
    /// write of the next finish. Needs [`ScriptedTaskQueueRepository`] as the
    /// queue
    pub fn request_deletion_during_next_finish(&self, id: ResourceID) {
        let catalog = self.catalog.clone();
        self.catalog
            .get_one::<TaskQueueScript>()
            .unwrap()
            .interrupt_next_completion(async move {
                in_committed_transaction(&catalog, |catalog| async move {
                    catalog
                        .get_one::<dyn ResourceLifecycleService<TaskResource>>()
                        .unwrap()
                        .request_deletion(&[id])
                        .await
                        .unwrap();
                })
                .await;
            });
    }

    pub async fn update_conditions(
        &self,
        task: &TaskResourceState,
        patch: &ResourceConditionsPatch,
    ) -> Result<TaskResourceState, ResourceConditionUpdateError<TaskResource>> {
        self.catalog()
            .get_one::<dyn ResourceLifecycleService<TaskResource>>()
            .unwrap()
            .update_conditions(task.id(), task.headers().status_generation, patch)
            .await
    }

    pub async fn queue_is_empty(&self) -> bool {
        in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn TaskQueueRepository>()
                .unwrap()
                .stats()
                .await
                .unwrap()
                .is_empty()
        })
        .await
    }

    /// Claims the next queue entry of the kind, leaving its task as it is
    pub async fn claim_entry(&self, task_kind: &str) -> Option<TaskQueueEntry> {
        let task_kind = TaskKind::try_new(task_kind).unwrap();
        in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn TaskQueueRepository>()
                .unwrap()
                .claim(&task_kind, &WorkerId::new("test"), Utc::now(), &[])
                .await
                .unwrap()
        })
        .await
    }

    /// Claims the task, next in the queue of its kind, and records it
    /// `Running`, as the worker runtime does
    pub async fn claim_task(&self, id: &ResourceID) -> TaskExecution {
        let task_kind = self.task(id).await.spec().task_kind();
        let (entry, state) = in_committed_transaction(&self.catalog, |catalog| async move {
            catalog
                .get_one::<TaskQueueService>()
                .unwrap()
                .claim_next(&task_kind, &WorkerId::new("test"), &[], Utc::now())
                .await
                .unwrap()
                .unwrap()
        })
        .await;
        assert_eq!(entry.entry().task_id, *id);
        TaskExecution::start(
            self.catalog.clone(),
            self.catalog.get_one().unwrap(),
            entry,
            state,
            self.catalog
                .get_one::<TaskWorkersConfig>()
                .unwrap()
                .execution_identity,
            self.catalog.get_one::<TaskWorkerMetrics>().unwrap(),
        )
        .unwrap()
    }

    /// Operations denied to the identities of tasks of the kind
    pub fn denials_total(&self, task_kind: &str, mode: TaskExecutionIdentityMode) -> u64 {
        self.catalog
            .get_one::<TaskWorkerMetrics>()
            .unwrap()
            .denials_total
            .with_label_values(&[task_kind, mode.into()])
            .get()
    }

    /// Runs the queued task to its end
    pub async fn run_with(&self, worker: &impl TaskWorker, id: &ResourceID) {
        let mut execution = self.claim_task(id).await;
        let end = worker
            .execute(&mut execution, CancellationToken::new())
            .await;
        assert_matches!(end, Ok(TaskExecutionEnd::Finished));
        self.settle().await;
    }

    /// Runs the queued task to an internal error, and checks that the worker
    /// leaves the claim for its agent to end: the task stays `Running`
    pub async fn assert_left_to_agent(&self, worker: &impl TaskWorker, id: &ResourceID) {
        let mut execution = self.claim_task(id).await;
        let end = worker
            .execute(&mut execution, CancellationToken::new())
            .await;
        assert_matches!(end, Err(TaskExecutionError::Internal(_)));
        assert_eq!(
            self.status(id).await,
            odf::metadata::tasks::TaskStatus::Running
        );
    }

    /// Runs the queued task with a claim taken from it before the start, and
    /// checks that the worker stops on the lost claim: the task is queued again
    pub async fn execute_with_lost_claim(&self, worker: &impl TaskWorker, id: &ResourceID) {
        let mut stale = self.claim_task(id).await;
        Self::abandon_claim(&stale).await;
        let end = worker.execute(&mut stale, CancellationToken::new()).await;
        assert_matches!(end, Err(TaskExecutionError::ClaimLost));
        assert_eq!(
            self.status(id).await,
            odf::metadata::tasks::TaskStatus::Queued
        );
    }

    /// Cuts the execution off once `started` completes
    pub async fn run_until(
        &self,
        worker: &impl TaskWorker,
        execution: &mut TaskExecution,
        started: impl Future<Output = ()>,
    ) {
        tokio::select! {
            end = worker.execute(execution, CancellationToken::new()) => {
                panic!("The execution ended early: {end:?}")
            }
            () = started => {}
        }
    }

    /// Shuts the worker down once `started` completes, and checks that it keeps
    /// its claim
    pub async fn shut_down_after(
        &self,
        worker: &impl TaskWorker,
        id: &ResourceID,
        started: impl Future<Output = ()>,
    ) {
        let mut execution = self.claim_task(id).await;
        let shutdown = CancellationToken::new();
        let (end, ()) = tokio::join!(worker.execute(&mut execution, shutdown.clone()), async {
            started.await;
            shutdown.cancel();
        });
        assert_matches!(end, Ok(TaskExecutionEnd::ShutDown));
        assert_eq!(
            self.status(id).await,
            odf::metadata::tasks::TaskStatus::Running
        );
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.catalog
            .get_one::<dyn SystemTimeSource>()
            .unwrap()
            .now()
    }

    /// Moves the fake clock on
    pub fn advance_clock(&self, duration: TimeDelta) {
        self.catalog
            .get_one::<FakeSystemTimeSource>()
            .unwrap()
            .advance(duration);
    }

    pub async fn status(&self, id: &ResourceID) -> odf::metadata::tasks::TaskStatus {
        Self::lifecycle(&self.task(id).await).status
    }

    pub async fn outcome(&self, id: &ResourceID) -> odf::metadata::tasks::TaskOutcome {
        Self::lifecycle(&self.task(id).await).outcome.unwrap()
    }

    pub async fn result<T: DeserializeOwned>(&self, id: &ResourceID) -> T {
        let outcome = self.outcome(id).await;
        let odf::metadata::tasks::TaskOutcome::Success(success) = outcome else {
            panic!("The task did not succeed: {outcome:?}");
        };
        TaskPayload::from_success(success).unwrap()
    }

    pub async fn failure(&self, id: &ResourceID) -> odf::metadata::tasks::TaskOutcomeFailed {
        let outcome = self.outcome(id).await;
        let odf::metadata::tasks::TaskOutcome::Failed(failed) = outcome else {
            panic!("The task did not fail: {outcome:?}");
        };
        failed
    }

    /// The typed error of the failed task
    pub async fn failure_payload<P: TaskErrorPayload>(&self, id: &ResourceID) -> P {
        P::from_task_error(&self.failure(id).await.error.unwrap())
            .unwrap()
            .unwrap()
    }

    /// Takes the claim from its execution, as if it had crashed: the task is
    /// queued again
    pub async fn abandon_claim(execution: &TaskExecution) {
        execution
            .reschedule_after_crash("abandoned by the test", 1)
            .await
            .unwrap();
    }

    /// [`Self::abandon_claim`] while a worker runs the task's execution
    pub async fn abandon_claim_of(&self, id: &ResourceID) {
        let task_kind = self.task(id).await.spec().task_kind();
        let claimed = in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn TaskQueueRepository>()
                .unwrap()
                .list_claimed(&task_kind)
                .await
                .unwrap()
        })
        .await;
        let entry = claimed
            .into_iter()
            .find(|entry| entry.task_id == *id)
            .expect("The task is not claimed");
        let execution = TaskExecution::load(
            self.catalog.clone(),
            self.catalog.get_one().unwrap(),
            entry.try_into().unwrap(),
        )
        .await
        .unwrap();
        Self::abandon_claim(&execution).await;
    }

    /// Applies a `Probe` task, which has no target, as an administrator
    pub async fn apply_probe_as_admin(&self) -> TaskResourceState {
        self.apply_task_as_admin(Self::probe_spec(serde_json::json!({})))
            .await
    }

    pub fn expect_rejected(
        decision: ApplyResourceApplicationDecision<TaskResource>,
    ) -> ApplyResourceRejection {
        match decision {
            ApplyResourceApplicationDecision::Rejected(rejection) => rejection,
            ApplyResourceApplicationDecision::Applied(result) => {
                panic!("expected a rejection, the task was applied: {result:?}")
            }
        }
    }

    pub async fn check_operation(
        &self,
        actor: &str,
        request: &ResourceOperationRequest<'_, TaskResource>,
    ) -> Result<(), ResourceOperationError> {
        self.catalog
            .get_one::<dyn ResourceOperationGuard<TaskResource>>()
            .unwrap()
            .check_operation(&Self::principal(actor), request)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
