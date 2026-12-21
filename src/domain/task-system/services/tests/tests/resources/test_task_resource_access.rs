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
    ApplyResourceApplicationDecision,
    ApplyResourcePlanningDecision,
    ApplyResourceRejectionCategory,
    ApplyResourceUseCaseError,
    DeclarativeResourceState,
    ResourceListTargets,
    ResourceOperation,
    ResourceOperationError,
    ResourceOperationRequest,
};
use kamu_task_system::{
    TaskExecutionIdentityMode,
    TaskResource,
    TaskResourceSpecInput,
    TaskWorkersConfig,
};
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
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

    fn of_apply(result: Result<(), ApplyResourceUseCaseError<TaskResource>>) -> Self {
        match result {
            Ok(()) => Self::Allowed,
            Err(err) => {
                assert_matches!(err, ApplyResourceUseCaseError::Access(_));
                Self::Denied
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_maintainers_of_the_target_create_tasks() {
    let specs = [
        json!({"kind": "Transform", "target": "Dataset:alice/foo"}),
        BaseTaskServiceHarness::webhook_delivery_spec("alice/foo", Uuid::new_v4()),
    ];

    for (mode, maintainer) in [
        (TaskExecutionIdentityMode::Enforce, Outcome::Allowed),
        // The task would run with the permissions of the node
        (TaskExecutionIdentityMode::LogOnly, Outcome::Denied),
    ] {
        let harness = TaskAccessHarness::new(mode).await;

        for (actor, expected) in [
            ("alice", &maintainer),
            ("maintainer", &maintainer),
            ("editor", &Outcome::Denied),
            ("reader", &Outcome::Denied),
            (ADMIN, &Outcome::Allowed),
        ] {
            for spec in &specs {
                let case = format!("{actor}, {mode:?}, {}", spec["kind"]);

                let planned = harness.plan_task(actor, None, None, spec.clone()).await;
                assert_eq!(&Outcome::of_apply(planned.map(|_| ())), expected, "{case}");

                let applied = harness.apply_task(actor, None, None, spec.clone()).await;
                if let Ok(decision) = &applied {
                    assert_matches!(
                        decision,
                        ApplyResourceApplicationDecision::Applied(result)
                            if result.state.headers().account == harness.dataset.account,
                        "{case}"
                    );
                }
                assert_eq!(&Outcome::of_apply(applied.map(|_| ())), expected, "{case}");
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_only_administrators_create_tasks_without_a_target() {
    let harness = BaseTaskServiceHarness::new().await;
    let spec = BaseTaskServiceHarness::probe_spec(json!({}));

    let applied = harness.apply_task("alice", None, None, spec).await;
    assert_eq!(Outcome::of_apply(applied.map(|_| ())), Outcome::Denied);

    harness.apply_probe_as_admin().await;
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
    use Outcome::{Allowed, Denied, Hidden};

    // Read, delete, update; then update in `LogOnly`, where the task runs with
    // the permissions of the node
    let cases = [
        ("alice", [Allowed, Allowed, Allowed], Denied),
        ("maintainer", [Allowed, Allowed, Allowed], Denied),
        ("editor", [Allowed, Denied, Denied], Denied),
        ("reader", [Allowed, Denied, Denied], Denied),
        ("stranger", [Hidden, Hidden, Hidden], Denied),
        (ADMIN, [Allowed, Allowed, Allowed], Allowed),
    ];

    for mode in [
        TaskExecutionIdentityMode::Enforce,
        TaskExecutionIdentityMode::LogOnly,
    ] {
        let harness = TaskAccessHarness::new(mode).await;
        let transform = harness
            .apply_task_as_admin(json!({"kind": "Transform", "target": "Dataset:alice/foo"}))
            .await;
        let webhook_delivery = harness
            .apply_task_as_node(
                "alice",
                BaseTaskServiceHarness::webhook_delivery_spec("alice/foo", Uuid::new_v4()),
            )
            .await;

        for task in [&transform, &webhook_delivery] {
            let account = &task.headers().account;
            let kind = task.spec().kind();
            let new_spec = TaskResourceSpecInput::Canonical(task.spec().clone());

            for (actor, [read, delete, update], update_in_log_only) in &cases {
                let update = match mode {
                    TaskExecutionIdentityMode::Enforce => update,
                    TaskExecutionIdentityMode::LogOnly => update_in_log_only,
                };
                for (operation, expected) in [
                    (ResourceOperation::Read { resource: task }, read),
                    (ResourceOperation::Delete { resource: task }, delete),
                    (
                        ResourceOperation::Update {
                            current: task,
                            new_spec: &new_spec,
                        },
                        update,
                    ),
                ] {
                    let request = ResourceOperationRequest { account, operation };
                    assert_eq!(
                        &Outcome::of(harness.check_operation(actor, &request).await),
                        expected,
                        "{actor}, {kind}, {mode:?}"
                    );
                }
            }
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

// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Alice's dataset `foo`, shared with an account per permission that is named
/// after the role holding it
#[oop::extend(BaseTaskServiceHarness, base)]
struct TaskAccessHarness {
    base: BaseTaskServiceHarness,
    dataset: odf::metadata::datasets::DatasetHandle,
}

impl TaskAccessHarness {
    async fn new(execution_identity: TaskExecutionIdentityMode) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            workers_config: TaskWorkersConfig {
                execution_identity,
                ..TaskWorkersConfig::default()
            },
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        let dataset = base.add_dataset("alice", "foo").await;
        for (account, permission) in [
            ("maintainer", DatasetPermission::Maintain),
            ("editor", DatasetPermission::Write),
            ("reader", DatasetPermission::Read),
        ] {
            base.grant(account, &dataset, permission);
        }
        Self { base, dataset }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
