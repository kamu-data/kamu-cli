// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::TimeDelta;
use event_sourcing::GetEventsOpts;
use init_on_startup::InitOnStartup;
use internal_error::InternalError;
use kamu_resources::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourceUseCase,
    DeclarativeResource,
    ManagedResource,
    RequestAccountResourcesDeletionUseCase,
    RequestResourcesDeletionUseCase,
    ResourceController,
    ResourceEvent,
    ResourceEventCreated,
    ResourceEventStore,
    ResourceID,
    ResourceLifecycleMessage,
    ResourcePhase,
    ResourceSpecPreApply,
};
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    BaseResourceServiceHarnessOpts,
    ResourcePersistenceService,
    TestResource,
    TestResourceAppendingPreApply,
    TestResourceClearingPreApply,
    TestResourceControllerSpec,
    TestResourceReconcilerProvider,
    TestResourceSpec,
    TestResourceState,
    register_test_condition_schema_dispatchers,
};
use kamu_resources_services::{SimpleResourceController, register_resource_service_layer};
use messaging_outbox::{
    Message,
    MockOutbox,
    OutboxMessageBoundary,
    OutboxMessageBridge,
    OutboxProvider,
};
use time_source::FakeSystemTimeSource;
use tokio_stream::StreamExt;

use crate::tests::utils::make_resource_params;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
pub enum SpecPreApplyKind {
    #[default]
    None,
    Appending,
    Clearing,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ResourceServiceLayerTestHarnessOpts {
    pub base_opts: BaseResourceServiceHarnessOpts,
    pub reconciler_provider: TestResourceReconcilerProvider,
    pub spec_pre_apply: SpecPreApplyKind,
}

impl Default for ResourceServiceLayerTestHarnessOpts {
    fn default() -> Self {
        Self {
            base_opts: BaseResourceServiceHarnessOpts::default(),
            reconciler_provider: TestResourceReconcilerProvider::default(),
            spec_pre_apply: SpecPreApplyKind::None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseResourceServiceHarness, base)]
pub struct ResourceServiceLayerTestHarness {
    base: BaseResourceServiceHarness,
    catalog: dill::Catalog,
}

impl ResourceServiceLayerTestHarness {
    pub fn new() -> Self {
        Self::new_with_opts(ResourceServiceLayerTestHarnessOpts::default())
    }

    pub fn new_with_mock_outbox(mock_outbox: MockOutbox) -> Self {
        Self::new_with_opts(ResourceServiceLayerTestHarnessOpts {
            base_opts: BaseResourceServiceHarnessOpts {
                outbox_provider: OutboxProvider::Mock(mock_outbox),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    pub fn new_with_mock_outbox_and_reconciler(
        mock_outbox: MockOutbox,
        reconciler_provider: TestResourceReconcilerProvider,
    ) -> Self {
        Self::new_with_opts(ResourceServiceLayerTestHarnessOpts {
            base_opts: BaseResourceServiceHarnessOpts {
                outbox_provider: OutboxProvider::Mock(mock_outbox),
                ..Default::default()
            },
            reconciler_provider,
            ..Default::default()
        })
    }

    /// Messages wait in the outbox, so each step runs only when a test calls
    /// it
    pub fn dispatching(reconciler_provider: TestResourceReconcilerProvider) -> Self {
        Self::new_dispatching(reconciler_provider, false, false)
    }

    /// Like [`Self::dispatching`]; writes roll back with the transaction they
    /// ran in
    pub fn dispatching_transactional(reconciler_provider: TestResourceReconcilerProvider) -> Self {
        Self::new_dispatching(reconciler_provider, true, false)
    }

    /// Like [`Self::dispatching`]; time stands still
    pub fn dispatching_with_fake_time(reconciler_provider: TestResourceReconcilerProvider) -> Self {
        Self::new_dispatching(reconciler_provider, false, true)
    }

    fn new_dispatching(
        reconciler_provider: TestResourceReconcilerProvider,
        transactional: bool,
        fake_time: bool,
    ) -> Self {
        Self::new_with_opts(ResourceServiceLayerTestHarnessOpts {
            base_opts: BaseResourceServiceHarnessOpts {
                outbox_provider: OutboxProvider::Dispatching,
                transactional,
                fake_time,
                ..Default::default()
            },
            reconciler_provider,
            ..Default::default()
        })
    }

    pub fn new_with_opts(opts: ResourceServiceLayerTestHarnessOpts) -> Self {
        // In the base catalog, where the outbox agent finds the controller
        let base = BaseResourceServiceHarness::new_with_opts_and_additional_dependencies(
            opts.base_opts,
            |b| {
                register_resource_service_layer::<TestResourceControllerSpec>(b);
                register_test_condition_schema_dispatchers(b);
                opts.reconciler_provider.embed_into_catalog(b);

                match opts.spec_pre_apply {
                    SpecPreApplyKind::None => {}
                    SpecPreApplyKind::Appending => {
                        b.add_value(TestResourceAppendingPreApply {
                            suffix: "-prepared".to_string(),
                        })
                        .bind::<dyn ResourceSpecPreApply<TestResource>, TestResourceAppendingPreApply>(
                        );
                    }
                    SpecPreApplyKind::Clearing => {
                        b.add_value(TestResourceClearingPreApply)
                            .bind::<dyn ResourceSpecPreApply<TestResource>, TestResourceClearingPreApply>();
                    }
                }
            },
        );
        let catalog = base.catalog().clone();

        Self { base, catalog }
    }

    pub fn catalog(&self) -> &dill::Catalog {
        &self.catalog
    }

    /// Needs `fake_time`
    pub fn advance_time(&self, delta: TimeDelta) {
        self.catalog()
            .get_one::<FakeSystemTimeSource>()
            .unwrap()
            .advance(delta);
    }

    pub async fn load(&self, id: &ResourceID) -> TestResource {
        BaseResourceServiceHarness::load_resource(&self.catalog, id).await
    }

    pub fn apply_test_uc(&self) -> Arc<dyn ApplyResourceUseCase<TestResource>> {
        self.catalog.get_one().unwrap()
    }

    pub fn request_deletion_test_uc(
        &self,
    ) -> Arc<dyn RequestResourcesDeletionUseCase<TestResource>> {
        self.catalog.get_one().unwrap()
    }

    pub fn request_account_resources_deletion_uc(
        &self,
    ) -> Arc<dyn RequestAccountResourcesDeletionUseCase> {
        self.catalog.get_one().unwrap()
    }

    pub async fn request_resources_deletion(
        &self,
        account_id: odf::AccountID,
        ids: Vec<ResourceID>,
    ) {
        self.request_deletion_test_uc()
            .execute(account_id, ids)
            .await
            .unwrap();
    }

    pub async fn request_account_resources_deletion(&self, account_id: odf::AccountID) {
        self.request_account_resources_deletion_uc()
            .execute(account_id)
            .await
            .unwrap();
    }

    /// Completes the background work the test left behind, housekeeping aside
    /// ([`kamu_resources_services::BackgroundWorkFinalizer`])
    pub async fn settle(&self) {
        self.base.settle().await;
    }

    /// One `process` call of the type's simple controller
    pub async fn process(&self, id: &ResourceID) -> Result<(), InternalError> {
        self.catalog()
            .get_one::<dyn ResourceController>()
            .unwrap()
            .process(id)
            .await
    }

    /// The startup job of the type's simple controller, as a process start
    /// runs it
    pub async fn run_startup_scan(&self) {
        self.catalog()
            .get_one::<SimpleResourceController<TestResourceControllerSpec>>()
            .unwrap()
            .run_initialization()
            .await
            .unwrap();
    }

    pub async fn apply_and_assert_snapshot(
        &self,
        account_handle: &odf::ResourceOwnerHandle,
        name: &str,
    ) -> (ResourceID, kamu_resources::ResourceSnapshot) {
        let id = self.apply_and_get_id(account_handle, name).await;
        let snapshot = self.get_snapshot_by_id(&id).await.unwrap();
        (id, snapshot)
    }

    /// Applies a new spec `value` to the existing resource `id`
    pub async fn update_spec(
        &self,
        account_handle: &odf::ResourceOwnerHandle,
        id: ResourceID,
        name: &str,
        value: &str,
    ) {
        let params = ApplyResourceParams {
            id: Some(id),
            ..BaseResourceServiceHarness::make_apply_params(
                account_handle.clone(),
                Some(name),
                TestResourceSpec {
                    value: value.to_string(),
                },
            )
        };

        self.apply_test_uc()
            .apply(params)
            .await
            .unwrap()
            .expect_applied();
    }

    /// Applies one resource per name, in order
    pub async fn apply_all(
        &self,
        account_handle: &odf::ResourceOwnerHandle,
        names: &[impl AsRef<str>],
    ) -> Vec<ResourceID> {
        let mut ids = Vec::with_capacity(names.len());
        for name in names {
            ids.push(self.apply_and_get_id(account_handle, name.as_ref()).await);
        }
        ids
    }

    /// Applies one resource per name, all of one owner, and requests their
    /// deletion
    pub async fn apply_and_request_deletion<const N: usize>(
        &self,
        names: [&str; N],
    ) -> [ResourceID; N] {
        let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
        let ids = self.apply_all(&account_handle, &names).await;
        self.request_resources_deletion(account_handle.did, ids.clone())
            .await;
        ids.try_into().unwrap()
    }

    pub async fn assert_cleanup_failed(&self, id: &ResourceID) {
        let resource = self.load(id).await;
        assert_eq!(resource.status().phase, ResourcePhase::Deleting);
        BaseResourceServiceHarness::assert_reconciliation_error(
            resource.status(),
            Some("cleanup-failed"),
        );
    }

    pub async fn assert_deleted(&self, ids: &[ResourceID]) {
        for id in ids {
            assert!(self.is_deleted(id).await, "expected {id} to be deleted");
        }
    }

    pub async fn assert_live(&self, id: &ResourceID) {
        let snapshot = self.get_snapshot_by_id(id).await.unwrap();
        assert!(
            snapshot.headers.deletion_requested_at.is_none(),
            "expected {id} to be live"
        );
    }

    async fn save(&self, resource: &mut TestResource) {
        self.catalog()
            .get_one::<dyn ResourcePersistenceService<TestResource>>()
            .unwrap()
            .save(resource)
            .await
            .unwrap();
    }

    /// Stores the resource as being deleted through its aggregate, with no
    /// lifecycle message
    pub async fn request_deletion_of(&self, id: ResourceID) {
        let mut resource = self.load(&id).await;
        resource
            .try_request_deletion(self.time_source().now())
            .unwrap();
        self.save(&mut resource).await;
    }

    /// Stores the resource being deleted as deleted through its aggregate,
    /// with no lifecycle message
    pub async fn complete_deletion_of(&self, id: ResourceID) {
        let mut resource = self.load(&id).await;
        resource
            .try_complete_deletion(self.time_source().now())
            .unwrap();
        self.save(&mut resource).await;
    }

    pub async fn events(&self, id: ResourceID) -> Vec<ResourceEvent<TestResourceSpec>> {
        self.catalog()
            .get_one::<ResourceEventStore<TestResourceState>>()
            .unwrap()
            .get_events(&id, GetEventsOpts::default())
            .map(|result| result.unwrap().1)
            .collect()
            .await
    }

    /// The first event of the resource, which creates it
    pub async fn created_event(&self, id: ResourceID) -> ResourceEventCreated<TestResourceSpec> {
        match self.events(id).await.into_iter().next() {
            Some(ResourceEvent::Created(created)) => created,
            other => panic!("unexpected first event: {other:?}"),
        }
    }

    /// Needs `OutboxProvider::Dispatching`, whose messages stay in the outbox
    pub async fn lifecycle_messages(&self) -> Vec<ResourceLifecycleMessage> {
        self.raw_messages_since(0)
            .await
            .into_iter()
            .map(|content| serde_json::from_value(content).unwrap())
            .collect()
    }

    /// The JSON of every lifecycle message posted after the first `mark`, as
    /// the outbox stores it. Needs `OutboxProvider::Dispatching`
    pub async fn raw_messages_since(&self, mark: usize) -> Vec<serde_json::Value> {
        self.catalog()
            .get_one::<dyn OutboxMessageBridge>()
            .unwrap()
            .get_messages_by_producer(
                self.catalog(),
                ResourceLifecycleMessage::PRODUCER_NAME,
                OutboxMessageBoundary::default(),
                usize::MAX,
            )
            .await
            .unwrap()
            .into_iter()
            .skip(mark)
            .map(|message| message.content_json)
            .collect()
    }

    pub async fn apply_and_get_id(
        &self,
        account_handle: &odf::ResourceOwnerHandle,
        name: &str,
    ) -> ResourceID {
        let params = make_resource_params(account_handle.clone(), name);
        let decision = self.apply_test_uc().apply(params).await.unwrap();

        match decision {
            ApplyResourceApplicationDecision::Applied(result) => result.id,
            ApplyResourceApplicationDecision::Rejected(r) => {
                panic!("apply rejected: {:?}", r.message)
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
