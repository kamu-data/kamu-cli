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
use event_sourcing::Aggregate;
use init_on_startup::InitOnStartup;
use kamu_configuration::{
    SecretSetResource,
    SecretSetSpecInput,
    VariableSetResource,
    VariableSetSpecInput,
};
use kamu_configuration_services::testing::BaseConfigurationServiceHarness;
use kamu_configuration_services::{SecretSetControllerSpec, VariableSetControllerSpec};
use kamu_resources::{
    ApplyResourceAccessCheck,
    ApplyResourceAccountSource,
    ApplyResourceParams,
    EventSourcedResource,
    ResourceID,
    ResourceLifecycleService,
    ResourcePhase,
};
use kamu_resources_services::testing::{BaseResourceServiceHarness, ResourcePersistenceService};
use kamu_resources_services::{SimpleResourceController, SimpleResourceControllerSpec};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// The real types with their controllers. Stuck states are written without
// the controllers, as a crash would leave them; the startup scan of the next
// process finds them in storage.
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_variable_set_left_reconciling_is_reconciled_after_restart() {
    let harness = ControllersHarness::new().await;

    let id = harness
        .apply_variable_set_unsettled("vars", [("A", "1"), ("B", "2")])
        .await;
    harness.start_variable_set_reconciliation(&id).await;
    assert_eq!(
        harness.variable_set_phase(&id).await,
        ResourcePhase::Reconciling
    );
    assert_eq!(harness.variable_set_projection_entry_count(&id).await, 0);

    harness
        .run_startup_scan::<VariableSetControllerSpec>()
        .await;

    assert_eq!(harness.variable_set_phase(&id).await, ResourcePhase::Ready);
    assert_eq!(harness.variable_set_projection_entry_count(&id).await, 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_failing_secret_set_does_not_delay_variable_sets() {
    let harness = ControllersHarness::new().await;

    let failing_id = harness.create_secret_set_with_undecryptable_secret().await;
    harness.run_startup_scan::<SecretSetControllerSpec>().await;
    let first_id = harness
        .apply_variable_set(&harness.owner, "first", [("A", "1")])
        .await;
    let second_id = harness
        .apply_variable_set(&harness.owner, "second", [("B", "2")])
        .await;

    assert_eq!(
        harness.variable_set_phase(&first_id).await,
        ResourcePhase::Ready
    );
    assert_eq!(
        harness.variable_set_phase(&second_id).await,
        ResourcePhase::Ready
    );

    // A transient failure, left for the next start, and the `VariableSet`
    // controller is a consumer of its own
    assert_eq!(
        harness.secret_set_phase(&failing_id).await,
        ResourcePhase::Failed
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseConfigurationServiceHarness, base)]
struct ControllersHarness {
    base: BaseConfigurationServiceHarness,
    owner: odf::ResourceOwnerHandle,
}

impl ControllersHarness {
    async fn new() -> Self {
        let base = BaseConfigurationServiceHarness::new();
        let owner = base.ensure_test_account("test-owner").await;
        Self { base, owner }
    }

    /// Applies a `VariableSet` and leaves its reconciliation to a later drain
    async fn apply_variable_set_unsettled(
        &self,
        name: &str,
        variables: impl IntoIterator<Item = (&'static str, &'static str)>,
    ) -> ResourceID {
        let spec = VariableSetSpecInput::new(odf::meta::config::VariableSetSpecInput {
            variables: odf::meta::config::Variables {
                entries: variables
                    .into_iter()
                    .map(|(name, value)| {
                        (
                            name.to_string(),
                            odf::meta::config::Variable {
                                value: value.to_string(),
                            },
                        )
                    })
                    .collect(),
            },
        });

        self.apply_variable_use_case()
            .apply(ApplyResourceParams {
                account_source: ApplyResourceAccountSource::Manifest,
                access_check: ApplyResourceAccessCheck::ByGuard,
                id: None,
                headers: BaseResourceServiceHarness::make_headers_input(self.owner.clone(), name)
                    .into(),
                spec,
                provenance: BaseResourceServiceHarness::make_provenance(),
            })
            .await
            .unwrap()
            .expect_applied()
            .id
    }

    /// The first phase of a reconciliation, as a controller that crashed
    /// right after it would leave the resource
    async fn start_variable_set_reconciliation(&self, id: &ResourceID) {
        let lifecycle_service: Arc<dyn ResourceLifecycleService<VariableSetResource>> =
            self.catalog().get_one().unwrap();
        lifecycle_service
            .begin_reconciliation(id, None)
            .await
            .unwrap()
            .expect("the applied resource needs reconciliation");
    }

    /// A `SecretSet` whose secret claims an encoding it does not have, written
    /// past the pre-apply hook, so that every reconciliation of it fails
    async fn create_secret_set_with_undecryptable_secret(&self) -> ResourceID {
        let spec = SecretSetSpecInput::new(odf::meta::config::SecretSetSpecInput {
            secrets: odf::meta::config::Secrets {
                entries: [(
                    "TOKEN".to_string(),
                    odf::meta::config::Secret {
                        value: "not-a-jwe".to_string(),
                        content_encoding: Some("jwe".to_string()),
                    },
                )]
                .into(),
            },
        });

        let id = self.resource_repo().new_resource_id().await.unwrap();
        let headers =
            BaseResourceServiceHarness::make_headers_input(self.owner.clone(), "undecryptable");
        let event = SecretSetResource::make_created_event(
            Utc::now(),
            id,
            headers,
            spec,
            &BaseResourceServiceHarness::make_provenance(),
        );
        let mut resource = SecretSetResource::from_aggregate(Aggregate::new(id, event).unwrap());

        let persistence_service: Arc<dyn ResourcePersistenceService<SecretSetResource>> =
            self.catalog().get_one().unwrap();
        persistence_service.create(&mut resource).await.unwrap();

        id
    }

    /// The startup job of a controller, as a process start runs it
    async fn run_startup_scan<S: SimpleResourceControllerSpec>(&self) {
        self.catalog()
            .get_one::<SimpleResourceController<S>>()
            .unwrap()
            .run_initialization()
            .await
            .unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
