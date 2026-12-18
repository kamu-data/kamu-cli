// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_datasets::DatasetPermission;
use kamu_resources::{
    ApplyResourcePlanningDecision,
    ApplyResourceRejectionCategory,
    ApplyResourceUseCaseError,
    DeclarativeResourceState,
    ResourceListTargets,
    ResourceOperation,
    ResourceOperationError,
    ResourceOperationRequest,
};
use kamu_task_system::TaskResourceSpecInput;
use kamu_task_system_services::testing::BaseTaskServiceHarness;
use pretty_assertions::{assert_eq, assert_matches};
use serde_json::json;
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const ADMIN: &str = BaseTaskServiceHarness::ADMIN;

#[derive(Debug, PartialEq)]
enum Outcome {
    Allowed,
    Denied,
    Hidden,
}

impl Outcome {
    fn of(result: Result<(), ResourceOperationError>) -> Self {
        match result {
            Ok(()) => Self::Allowed,
            Err(ResourceOperationError::Access(_)) => Self::Denied,
            Err(ResourceOperationError::NotFound(_)) => Self::Hidden,
            Err(ResourceOperationError::Internal(err)) => panic!("{err:?}"),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_only_administrators_create_tasks() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;
    harness.grant("bob", &dataset, DatasetPermission::Maintain);
    let spec = json!({"kind": "Transform", "target": "Dataset:alice/foo"});

    for actor in ["alice", "bob"] {
        assert_matches!(
            harness.apply_task(actor, None, None, spec.clone()).await,
            Err(ApplyResourceUseCaseError::Access(_)),
            "{actor}"
        );
    }

    let state = harness.apply_task_as_admin(spec).await;
    assert_eq!(state.headers().account, dataset.account);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_only_the_node_creates_webhook_deliveries() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;
    let spec = BaseTaskServiceHarness::webhook_delivery_spec("alice/foo", Uuid::new_v4());

    for actor in ["alice", ADMIN] {
        assert_matches!(
            harness.apply_task(actor, None, None, spec.clone()).await,
            Err(ApplyResourceUseCaseError::Access(_)),
            "{actor}"
        );
        assert_matches!(
            harness.plan_task(actor, None, None, spec.clone()).await,
            Err(ApplyResourceUseCaseError::Access(_)),
            "{actor}"
        );
    }

    let task = harness.apply_task_as_node("alice", spec).await;
    assert_eq!(task.headers().account, dataset.account);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_an_unreadable_target_is_reported_as_missing() {
    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;

    for (dataset, account) in [("foo", None), ("missing", None), ("foo", Some("alice"))] {
        let spec = json!({"kind": "Transform", "target": format!("Dataset:alice/{dataset}")});
        let expected = (
            ApplyResourceRejectionCategory::ReferencedObjectMissing,
            format!("target dataset 'alice/{dataset}' not found"),
        );

        let applied = harness
            .apply_task("carol", account, None, spec.clone())
            .await
            .unwrap();
        let rejection = BaseTaskServiceHarness::expect_rejected(applied);
        assert_eq!(
            (rejection.category, rejection.message),
            expected,
            "{dataset}, {account:?}"
        );
        assert_matches!(
            harness.plan_task("carol", account, None, spec).await.unwrap(),
            ApplyResourcePlanningDecision::Rejected(rejection)
                if (rejection.category, rejection.message.clone()) == expected,
            "{dataset}, {account:?}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_explicit_account_other_than_the_targets_owner_is_rejected() {
    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;

    let decision = harness
        .apply_task(
            ADMIN,
            Some("bob"),
            None,
            json!({"kind": "Transform", "target": "Dataset:alice/foo"}),
        )
        .await
        .unwrap();

    BaseTaskServiceHarness::expect_rejected(decision);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_access_to_a_task_follows_access_to_its_target() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;
    harness.grant("bob", &dataset, DatasetPermission::Maintain);
    harness.grant("carol", &dataset, DatasetPermission::Read);
    let transform = harness
        .apply_task_as_admin(json!({"kind": "Transform", "target": "Dataset:alice/foo"}))
        .await;
    let webhook_delivery = harness
        .apply_task_as_node(
            "alice",
            BaseTaskServiceHarness::webhook_delivery_spec("alice/foo", Uuid::new_v4()),
        )
        .await;

    // Read, delete, update. Only administrators update a task, as they create it
    let cases = [
        (
            "alice",
            [Outcome::Allowed, Outcome::Allowed, Outcome::Denied],
        ),
        ("bob", [Outcome::Allowed, Outcome::Allowed, Outcome::Denied]),
        (
            "carol",
            [Outcome::Allowed, Outcome::Denied, Outcome::Denied],
        ),
        ("dave", [Outcome::Hidden, Outcome::Hidden, Outcome::Denied]),
        (
            ADMIN,
            [Outcome::Allowed, Outcome::Allowed, Outcome::Allowed],
        ),
    ];

    for task in [&transform, &webhook_delivery] {
        let account = &task.headers().account;
        let kind = task.spec().kind();
        let new_spec = TaskResourceSpecInput::Canonical(task.spec().clone());

        let operations = [
            ResourceOperation::Read { resource: task },
            ResourceOperation::Delete { resource: task },
            ResourceOperation::Update {
                current: task,
                new_spec: &new_spec,
            },
        ]
        .map(|operation| ResourceOperationRequest { account, operation });

        for (actor, expected) in &cases {
            let mut outcomes = Vec::new();
            for request in &operations {
                outcomes.push(Outcome::of(harness.check_operation(actor, request).await));
            }
            assert_eq!(outcomes, expected, "{actor}, {kind}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_listing_another_account_is_for_administrators() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;
    harness.grant("carol", &dataset, DatasetPermission::Read);
    let request = ResourceOperationRequest {
        account: &dataset.account,
        operation: ResourceOperation::List { targets: None },
    };

    for (actor, expected) in [
        ("alice", Outcome::Allowed),
        ("carol", Outcome::Denied),
        (ADMIN, Outcome::Allowed),
    ] {
        assert_eq!(
            Outcome::of(harness.check_operation(actor, &request).await),
            expected,
            "{actor}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_listing_tasks_of_a_dataset_is_for_its_readers() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;
    let targets = |all_readable| ResourceListTargets {
        dataset_ids: vec![dataset.did.clone()],
        all_readable,
    };
    // Whoever calls the facade has checked that the principal reads the dataset
    let readable = targets(true);
    let unreadable = targets(false);

    for (actor, targets, expected) in [
        ("carol", &readable, Outcome::Allowed),
        ("carol", &unreadable, Outcome::Denied),
        ("alice", &unreadable, Outcome::Allowed),
        (ADMIN, &unreadable, Outcome::Allowed),
    ] {
        let request = ResourceOperationRequest {
            account: &dataset.account,
            operation: ResourceOperation::List {
                targets: Some(targets),
            },
        };
        assert_eq!(
            Outcome::of(harness.check_operation(actor, &request).await),
            expected,
            "{actor}, {targets:?}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_task_without_a_target_is_hidden_from_other_accounts() {
    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;
    let probe = harness.apply_probe_as_admin().await;
    let request = ResourceOperationRequest {
        account: &probe.headers().account,
        operation: ResourceOperation::Read { resource: &probe },
    };

    assert_eq!(
        Outcome::of(harness.check_operation("alice", &request).await),
        Outcome::Hidden
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
