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
use dill::CatalogBuilder;
use internal_error::InternalError;
use kamu_resources::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourceUseCase,
    DeclarativeResource,
    RequestAccountResourcesDeletionUseCase,
    RequestResourcesDeletionUseCase,
    ResourceController,
    ResourceControllerName,
    ResourceControllerState,
    ResourceControllerStateRepository,
    ResourceID,
    ResourcePhase,
    ResourceProcessOutcome,
    ResourceSpecSanitizer,
};
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    BaseResourceServiceHarnessOpts,
};
use kamu_resources_services::{
    SimpleResourceControllerSpec,
    register_resource_service_layer,
    register_resource_service_layer_without_controller,
};
use messaging_outbox::{MockOutbox, OutboxAgent, OutboxProvider};
use time_source::FakeSystemTimeSource;

use crate::tests::utils::{
    TestResource,
    TestResourceControllerSpec,
    TestResourceReconcilerProvider,
    TestResourceSpec,
    TestResourceSpecClearingSanitizer,
    TestResourceSpecSanitizer,
    make_resource_params,
    register_test_condition_schema_dispatchers,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
pub enum SanitizerKind {
    #[default]
    None,
    Appending,
    Clearing,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ResourceServiceLayerTestHarnessOpts {
    pub base_opts: BaseResourceServiceHarnessOpts,
    pub reconciler_provider: TestResourceReconcilerProvider,
    pub sanitizer: SanitizerKind,
    /// Whether the controller runtime drives the test type through its simple
    /// controller adapter, which `settle` drains. Without it, the test brings
    /// its own controller and runtime.
    pub simple_controller: bool,
}

impl Default for ResourceServiceLayerTestHarnessOpts {
    fn default() -> Self {
        Self {
            base_opts: BaseResourceServiceHarnessOpts {
                outbox_provider: OutboxProvider::Immediate {
                    force_immediate: true,
                },
                ..Default::default()
            },
            reconciler_provider: TestResourceReconcilerProvider::default(),
            sanitizer: SanitizerKind::None,
            simple_controller: true,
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

    /// Like [`Self::dispatching`]; time stands still until `advance_time`, so
    /// backoffs end only then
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
        // The runtime drives the controllers of its own catalog, so it is
        // registered here, next to the adapter
        let base = BaseResourceServiceHarness::new_with_opts(BaseResourceServiceHarnessOpts {
            controller_runtime: false,
            ..opts.base_opts
        });

        let mut b = CatalogBuilder::new_chained(base.catalog());
        if opts.simple_controller {
            register_resource_service_layer::<TestResourceControllerSpec>(&mut b);
            BaseResourceServiceHarness::register_controller_runtime(&mut b);
        } else {
            register_resource_service_layer_without_controller::<TestResource>(&mut b);
        }
        register_test_condition_schema_dispatchers(&mut b);
        opts.reconciler_provider.embed_into_catalog(&mut b);

        match opts.sanitizer {
            SanitizerKind::None => {}
            SanitizerKind::Appending => {
                b.add_value(TestResourceSpecSanitizer {
                    suffix: "-sanitized".to_string(),
                })
                .bind::<dyn ResourceSpecSanitizer<TestResource>, TestResourceSpecSanitizer>();
            }
            SanitizerKind::Clearing => {
                b.add_value(TestResourceSpecClearingSanitizer)
                    .bind::<dyn ResourceSpecSanitizer<TestResource>, TestResourceSpecClearingSanitizer>();
            }
        }

        let catalog = b.build();

        Self { base, catalog }
    }

    pub fn catalog(&self) -> &dill::Catalog {
        &self.catalog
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

    pub fn outbox_agent(&self) -> Arc<dyn OutboxAgent> {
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

    /// See [`kamu_resources_services::BackgroundWorkFinalizer`]
    pub async fn settle(&self) {
        self.base
            .background_work_finalizer()
            .finalize(&self.catalog)
            .await
            .unwrap();
    }

    /// One `process` call of the type's simple controller adapter
    pub async fn process(&self, id: &ResourceID) -> Result<ResourceProcessOutcome, InternalError> {
        self.catalog()
            .get_one::<dyn ResourceController>()
            .unwrap()
            .process(id)
            .await
    }

    /// The runtime's bookkeeping of the adapter for the resource
    pub async fn controller_state(&self, id: &ResourceID) -> ResourceControllerState {
        self.catalog()
            .get_one::<dyn ResourceControllerStateRepository>()
            .unwrap()
            .get_state(
                &ResourceControllerName::new(TestResourceControllerSpec::NAME),
                id,
            )
            .await
            .unwrap()
            .expect("the runtime keeps bookkeeping of every resource it processed")
    }

    /// Needs `fake_time`
    pub fn advance_time(&self, delta: TimeDelta) {
        self.catalog()
            .get_one::<FakeSystemTimeSource>()
            .unwrap()
            .advance(delta);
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
            headers: BaseResourceServiceHarness::make_headers_input(account_handle.clone(), name),
            spec: TestResourceSpec {
                value: value.to_string(),
            },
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
        let account_handle = odf::ResourceOwnerHandle::new_test("test-owner");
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

    pub async fn assert_gone(&self, ids: &[ResourceID]) {
        for id in ids {
            assert!(
                self.get_snapshot_by_id(id).await.is_none(),
                "expected snapshot for {id} to be gone"
            );
        }
    }

    pub async fn assert_exists(&self, id: &ResourceID) {
        assert!(
            self.get_snapshot_by_id(id).await.is_some(),
            "expected snapshot for {id} to exist"
        );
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
