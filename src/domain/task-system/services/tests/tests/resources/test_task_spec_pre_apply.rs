// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{
    ApplyResourceApplicationDecision,
    ApplyResourceOutcome,
    ApplyResourcePlanningDecision,
    ApplyResourceRejectionCategory,
    DeclarativeResourceState,
};
use kamu_task_system::{ProbeTaskKind, TypedTaskKind};
use kamu_task_system_services::testing::{BaseTaskServiceHarness, FakeDatasetTaskKind};
use pretty_assertions::{assert_eq, assert_matches};
use serde_json::json;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const ADMIN: &str = BaseTaskServiceHarness::ADMIN;

#[tokio::test]
async fn test_target_is_resolved_from_every_reference_form() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;

    let references = [
        json!("Dataset:alice/foo"),
        json!({"account": {"name": "alice"}, "name": "foo"}),
        json!({"id": dataset.id}),
        json!({"did": dataset.did.to_string()}),
    ];

    for reference in references {
        let state = harness
            .apply_task_as_admin(BaseTaskServiceHarness::fake_dataset_spec(
                reference.clone(),
                json!({}),
            ))
            .await;

        assert_eq!(state.spec().target(), Some(&dataset), "{reference}");
        assert_eq!(state.headers().account, dataset.account, "{reference}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_missing_target_dataset_is_rejected() {
    let harness = BaseTaskServiceHarness::new().await;

    let decision = harness
        .apply_task(
            ADMIN,
            None,
            None,
            BaseTaskServiceHarness::fake_dataset_spec("Dataset:alice/foo", json!({})),
        )
        .await
        .unwrap();

    let rejection = BaseTaskServiceHarness::expect_rejected(decision);
    assert_eq!(
        rejection.category,
        ApplyResourceRejectionCategory::ReferencedObjectMissing
    );
    assert_eq!(rejection.message, "target dataset 'alice/foo' not found");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_specs_the_node_cannot_run_are_rejected() {
    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;

    let cases = [
        (
            json!({"kind": FakeDatasetTaskKind::KIND}),
            format!(
                "a task of kind '{}' needs a target",
                FakeDatasetTaskKind::KIND
            ),
        ),
        (
            BaseTaskServiceHarness::fake_dataset_spec(
                "Dataset:alice/foo",
                json!({"serviceAccount": "User:bot"}),
            ),
            "serviceAccount is not supported yet".to_string(),
        ),
        (
            json!({"kind": "Teleport"}),
            "task kind 'Teleport' is not supported yet".to_string(),
        ),
        (
            json!({"kind": "Ingest", "target": "Dataset:alice/foo"}),
            "task kind 'Ingest' is not supported yet".to_string(),
        ),
        (
            BaseTaskServiceHarness::probe_spec(json!({"target": "Dataset:alice/foo"})),
            "unknown field `target`".to_string(),
        ),
        (
            BaseTaskServiceHarness::probe_spec(json!({"speed": 1})),
            "unknown field `speed`".to_string(),
        ),
    ];

    for (spec, expected_message) in cases {
        let decision = harness.apply_task(ADMIN, None, None, spec).await.unwrap();

        let rejection = BaseTaskServiceHarness::expect_rejected(decision);
        assert_eq!(
            rejection.category,
            ApplyResourceRejectionCategory::BusinessValidationFailed
        );
        assert!(
            rejection.message.starts_with(&expected_message),
            "{}",
            rejection.message
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_identical_reapply_changes_nothing() {
    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;

    for (name, spec) in [
        (
            "t1",
            BaseTaskServiceHarness::fake_dataset_spec("Dataset:alice/foo", json!({})),
        ),
        (
            "t2",
            BaseTaskServiceHarness::fake_dataset_spec("Dataset:alice/foo", json!({"value": 1})),
        ),
        (
            "t3",
            BaseTaskServiceHarness::probe_spec(json!({"duration": "1s"})),
        ),
    ] {
        let first = harness
            .apply_task(ADMIN, None, Some(name), spec.clone())
            .await
            .unwrap()
            .expect_applied();
        let second = harness
            .apply_task(ADMIN, None, Some(name), spec)
            .await
            .unwrap()
            .expect_applied();

        assert_eq!(second.outcome, ApplyResourceOutcome::Untouched, "{name}");
        assert_eq!(second.id, first.id, "{name}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_changed_spec_is_rejected_in_plan_and_apply() {
    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;
    harness
        .apply_task(
            ADMIN,
            None,
            Some("t1"),
            BaseTaskServiceHarness::fake_dataset_spec("Dataset:alice/foo", json!({})),
        )
        .await
        .unwrap()
        .expect_applied();
    let changed =
        BaseTaskServiceHarness::fake_dataset_spec("Dataset:alice/foo", json!({"value": 1}));

    assert_matches!(
        harness.plan_task(ADMIN, None, Some("t1"), changed.clone()).await.unwrap(),
        ApplyResourcePlanningDecision::Rejected(rejection)
            if rejection.category == ApplyResourceRejectionCategory::ImmutableFieldChanged
    );
    assert_matches!(
        harness.apply_task(ADMIN, None, Some("t1"), changed).await.unwrap(),
        ApplyResourceApplicationDecision::Rejected(rejection)
            if rejection.category == ApplyResourceRejectionCategory::ImmutableFieldChanged
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_reference_by_identity_keeps_matching_after_rename() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;
    let references = [
        json!({"id": dataset.id}),
        json!({"id": dataset.id, "name": "foo"}),
        json!({"id": dataset.id, "name": "bar"}),
        json!({"did": dataset.did, "account": {"name": "alice"}, "name": "foo"}),
    ];
    let cases = references.iter().enumerate().flat_map(|(i, reference)| {
        [None, Some("alice")].map(|account| {
            let name = format!("t{i}-{}", account.unwrap_or("default"));
            let spec = BaseTaskServiceHarness::fake_dataset_spec(reference.clone(), json!({}));
            (name, account, spec)
        })
    });
    let cases = cases.collect::<Vec<_>>();

    for (name, account, spec) in &cases {
        let applied = harness
            .apply_task(ADMIN, *account, Some(name), spec.clone())
            .await
            .unwrap()
            .expect_applied();
        assert_eq!(applied.state.spec().target(), Some(&dataset), "{name}");
    }

    harness.rename_dataset(&dataset, "bar").await;

    for (name, account, spec) in cases {
        let reapplied = harness
            .apply_task(ADMIN, account, Some(&name), spec)
            .await
            .unwrap()
            .expect_applied();
        assert_eq!(reapplied.outcome, ApplyResourceOutcome::Untouched, "{name}");
        assert_eq!(reapplied.state.spec().target(), Some(&dataset), "{name}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_defaults_are_stored() {
    let harness = BaseTaskServiceHarness::new().await;

    let state = harness.apply_probe_as_admin().await;

    let probe = ProbeTaskKind::read(state.spec()).unwrap();
    assert!(probe.params.outcome.is_some());
    assert!(probe.common.on_failure.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
