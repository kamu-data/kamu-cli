// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::sync::Arc;

use kamu_resources::{
    ApplyResourceOutcome,
    ApplyResourceParams,
    ApplyResourcePrecondition,
    ApplyResourceResult,
    ApplyResourceUseCaseError,
    DeclarativeResource,
    ResourceLifecycleMessageOutcome,
};
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    BaseResourceServiceHarnessOpts,
    ResourcePersistenceService,
    TestResource,
    TestResourceSpec,
};
use kamu_resources_services::{
    ApplyResourceExecution,
    ApplyResourcePlanExecutor,
    PlannedApplyResource,
    PlannedApplyResourceDecision,
};
use messaging_outbox::{MockOutbox, OutboxProvider};

use crate::tests::utils::{ApplyResourcePlanningHarness, make_fresh_aggregate};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_execute_create_returns_applied_created() {
    let mut mock_outbox = MockOutbox::new();
    BaseResourceServiceHarness::expect_applied_messages(
        &mut mock_outbox,
        1,
        Some(ResourceLifecycleMessageOutcome::Created),
    );

    let harness = ApplyResourcePlanExecutorHarness::new(mock_outbox);
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test");

    let plan = harness
        .make_plan(
            account_handle,
            "res-a",
            TestResourceSpec {
                value: "res-a".to_string(),
            },
        )
        .await;

    let result = harness.execute(plan).await;

    assert_eq!(result.outcome, ApplyResourceOutcome::Created);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_execute_update_returns_applied_updated() {
    let mut mock_outbox = MockOutbox::new();
    // One message for the initial create, one for the update
    BaseResourceServiceHarness::expect_applied_messages(
        &mut mock_outbox,
        1,
        Some(ResourceLifecycleMessageOutcome::Created),
    );
    BaseResourceServiceHarness::expect_applied_messages(
        &mut mock_outbox,
        1,
        Some(ResourceLifecycleMessageOutcome::Updated),
    );

    let harness = ApplyResourcePlanExecutorHarness::new(mock_outbox);
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test");

    // Create first
    let create_plan = harness
        .make_plan(
            account_handle.clone(),
            "res-a",
            TestResourceSpec {
                value: "initial".to_string(),
            },
        )
        .await;
    harness.execute(create_plan).await;

    // Then update
    let update_plan = harness
        .make_plan(
            account_handle,
            "res-a",
            TestResourceSpec {
                value: "updated".to_string(),
            },
        )
        .await;

    let result = harness.execute(update_plan).await;

    assert_eq!(result.outcome, ApplyResourceOutcome::Updated);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_execute_untouched_returns_applied_no_outbox_call() {
    let mut mock_outbox = MockOutbox::new();
    // Exactly one outbox call: for the initial create. None for the untouched
    // re-plan.
    BaseResourceServiceHarness::expect_applied_messages(
        &mut mock_outbox,
        1,
        Some(ResourceLifecycleMessageOutcome::Created),
    );

    let harness = ApplyResourcePlanExecutorHarness::new(mock_outbox);
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test");

    // Create the resource first (sends one outbox message)
    let create_plan = harness
        .make_plan(
            account_handle.clone(),
            "res-a",
            TestResourceSpec {
                value: "res-a".to_string(),
            },
        )
        .await;
    harness.execute(create_plan).await;

    // Re-plan with identical spec — action = Untouched, no outbox call
    let untouched_plan = harness
        .make_plan(
            account_handle,
            "res-a",
            TestResourceSpec {
                value: "res-a".to_string(),
            },
        )
        .await;

    let result = harness.execute(untouched_plan).await;

    assert_eq!(result.outcome, ApplyResourceOutcome::Untouched);

    // MockOutbox verifies at drop that post_message_as_json was called exactly
    // once (from create)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_execute_create_reports_a_taken_name() {
    // No message expected: nothing is written
    let harness = ApplyResourcePlanExecutorHarness::new(MockOutbox::new());

    // Another writer creates the resource after the plan was made
    let plan = harness
        .make_plan(
            ApplyResourcePlanExecutorHarness::account_handle(),
            "res-a",
            TestResourceSpec {
                value: "new-value".to_string(),
            },
        )
        .await;
    let winner = harness.store("res-a").await;

    assert_matches!(
        harness.make_executor().execute(plan).await,
        Ok(ApplyResourceExecution::NameTaken)
    );
    harness.assert_untouched(&winner).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_generated_name_is_the_type_and_the_id() {
    let harness = ApplyResourcePlanExecutorHarness::new(
        ApplyResourcePlanExecutorHarness::mock_outbox_for_create(),
    );

    let plan = harness.make_nameless_plan().await;
    let result = harness.execute(plan).await;

    assert_eq!(result.outcome, ApplyResourceOutcome::Created);
    assert_eq!(
        result.state.headers.name.as_str(),
        format!("testresource-{}", result.id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(ApplyResourcePlanningHarness, base)]
struct ApplyResourcePlanExecutorHarness {
    base: ApplyResourcePlanningHarness,
    persistence_svc: Arc<dyn ResourcePersistenceService<TestResource>>,
}

impl ApplyResourcePlanExecutorHarness {
    fn new(mock_outbox: MockOutbox) -> Self {
        let base = ApplyResourcePlanningHarness::new(BaseResourceServiceHarnessOpts {
            outbox_provider: OutboxProvider::Mock(mock_outbox),
            ..Default::default()
        });
        let persistence_svc = base.catalog().get_one().unwrap();

        Self {
            base,
            persistence_svc,
        }
    }

    /// Expects the applied message of one created resource
    fn mock_outbox_for_create() -> MockOutbox {
        let mut mock_outbox = MockOutbox::new();
        BaseResourceServiceHarness::expect_applied_messages(
            &mut mock_outbox,
            1,
            Some(ResourceLifecycleMessageOutcome::Created),
        );
        mock_outbox
    }

    fn account_handle() -> odf::ResourceOwnerHandle {
        odf::ResourceOwnerHandle::new_user_seeded("test")
    }

    /// Stores a resource as another writer would, without a message
    async fn store(&self, name: &str) -> TestResource {
        let (_, mut resource) = make_fresh_aggregate(Self::account_handle(), name);
        self.persistence_svc.create(&mut resource).await.unwrap();
        resource
    }

    fn make_nameless_params() -> ApplyResourceParams<TestResource> {
        BaseResourceServiceHarness::make_apply_params(
            Self::account_handle(),
            None,
            TestResourceSpec {
                value: "nameless".to_string(),
            },
        )
    }

    async fn plan(
        &self,
        params: ApplyResourceParams<TestResource>,
    ) -> Result<PlannedApplyResourceDecision<TestResource>, ApplyResourceUseCaseError<TestResource>>
    {
        let planner = self.make_planner();
        let maybe_existing = planner.find_existing_resource(&params).await?;
        planner
            .plan_internal(params, maybe_existing, ApplyResourcePrecondition::None)
            .await
    }

    async fn make_nameless_plan(&self) -> PlannedApplyResource<TestResource> {
        self.make_plan_of(Self::make_nameless_params()).await
    }

    async fn make_plan_of(
        &self,
        params: ApplyResourceParams<TestResource>,
    ) -> PlannedApplyResource<TestResource> {
        match self.plan(params).await.unwrap() {
            PlannedApplyResourceDecision::Planned(plan) => plan,
            PlannedApplyResourceDecision::Rejected(r) => panic!("plan rejected: {}", r.message),
        }
    }

    async fn execute(
        &self,
        plan: PlannedApplyResource<TestResource>,
    ) -> ApplyResourceResult<TestResource> {
        match self.make_executor().execute(plan).await.unwrap() {
            ApplyResourceExecution::Decided(decision) => decision.expect_applied(),
            ApplyResourceExecution::NameTaken => panic!("name taken"),
        }
    }

    async fn assert_untouched(&self, resource: &TestResource) {
        let stored = TestResource::load(resource.id(), self.event_store())
            .await
            .unwrap();
        assert_eq!(stored.spec(), resource.spec());
        assert_eq!(stored.headers().generation, 1);
    }

    fn make_executor(&self) -> ApplyResourcePlanExecutor<'_, TestResource> {
        ApplyResourcePlanExecutor::new(self.persistence_svc.as_ref(), self.outbox())
    }

    async fn make_plan(
        &self,
        account: odf::ResourceOwnerHandle,
        name: &str,
        spec: TestResourceSpec,
    ) -> PlannedApplyResource<TestResource> {
        let params = BaseResourceServiceHarness::make_apply_params(account, Some(name), spec);

        match self.plan(params).await.unwrap() {
            PlannedApplyResourceDecision::Planned(plan) => plan,
            PlannedApplyResourceDecision::Rejected(r) => {
                panic!("plan rejected: {:?}", r.message)
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
