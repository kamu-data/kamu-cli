// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_accounts::AccountLifecycleMessage;
use kamu_configuration_inmem::{
    InMemorySecretSetProjectionRepository,
    InMemoryVariableSetProjectionRepository,
};
use kamu_core::TenancyConfig;
use kamu_datasets::SecretsEncryptionConfig;
use kamu_resources::{ResourceLifecycleMessage, ResourceRetentionConfig};
use kamu_resources_services::BackgroundWorkFinalizer;
use messaging_outbox::{MessageDispatcherT, OutboxAgent, OutboxProvider};
use wakeup_listener::WakeupListenerMetrics;

use crate::utils::BaseGQLDatasetHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseGQLDatasetHarness, base_gql_harness)]
pub struct BaseGQLResourceHarness {
    base_gql_harness: BaseGQLDatasetHarness,
    pub catalog_base: dill::Catalog,
    finalizer: BackgroundWorkFinalizer,
}

impl BaseGQLResourceHarness {
    /// The resource and configuration components go into a catalog under the
    /// dataset harness's, which holds the outbox: its agent delivers to the
    /// consumers of its own catalog and of the ones it is chained on.
    pub async fn new_with_config(
        tenancy_config: TenancyConfig,
        outbox_provider: OutboxProvider,
    ) -> Self {
        let dispatching = matches!(outbox_provider, OutboxProvider::Dispatching);
        let resource_catalog = Self::make_resource_catalog(dispatching);

        let base_gql_harness = BaseGQLDatasetHarness::builder()
            .tenancy_config(tenancy_config)
            .base_catalog(&resource_catalog)
            .outbox_provider(outbox_provider)
            .build();
        let catalog_base = base_gql_harness.catalog().clone();

        let finalizer = if dispatching {
            catalog_base
                .get_one::<dyn OutboxAgent>()
                .unwrap()
                .run_initialization()
                .await
                .unwrap();
            BackgroundWorkFinalizer::for_dispatching_outbox()
        } else {
            BackgroundWorkFinalizer::for_immediate_outbox()
        };

        Self {
            base_gql_harness,
            catalog_base,
            finalizer,
        }
    }

    fn make_resource_catalog(dispatching: bool) -> dill::Catalog {
        let mut b = dill::CatalogBuilder::new();

        kamu_resources_inmem::register_dependencies(&mut b);
        b.add::<InMemoryVariableSetProjectionRepository>()
            .add::<InMemorySecretSetProjectionRepository>()
            .add_value(SecretsEncryptionConfig::sample());

        kamu_resources_services::register_dependencies(&mut b);
        kamu_configuration_services::register_dependencies(&mut b);
        b.add_value(ResourceRetentionConfig::default());

        b.add::<MessageDispatcherT<ResourceLifecycleMessage>>()
            .add::<MessageDispatcherT<AccountLifecycleMessage>>();

        if dispatching {
            b.add::<WakeupListenerMetrics>()
                .add::<kamu_messaging_outbox_inmem::InMemoryOutboxMessageBridge>()
                .add::<kamu_wakeup_listener_inmem::InMemoryWakeupHub>();
        }

        b.build()
    }

    /// See [`BackgroundWorkFinalizer`]
    pub async fn settle(&self) {
        self.finalizer.finalize(&self.catalog_base).await.unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
