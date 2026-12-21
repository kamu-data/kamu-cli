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
use kamu_task_system::TaskResourceSpec;
use kamu_task_system_services::testing::BaseTaskServiceHarness;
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
            .apply_task_as_admin(json!({"kind": "Transform", "target": reference}))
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
            json!({"kind": "Transform", "target": "Dataset:alice/foo"}),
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
            json!({"kind": "Transform"}),
            "a task of kind 'Transform' needs a target",
        ),
        (
            json!({"kind": "Transform", "target": "Dataset:alice/foo", "serviceAccount": "User:bot"}),
            "serviceAccount is not supported yet",
        ),
        (
            json!({"kind": "SyncFrom", "target": "Dataset:alice/foo", "source": {"url": "odf+https://a/b"}}),
            "task kind 'SyncFrom' is not supported yet",
        ),
    ];

    for (spec, expected_message) in cases {
        let decision = harness.apply_task(ADMIN, None, None, spec).await.unwrap();

        let rejection = BaseTaskServiceHarness::expect_rejected(decision);
        assert_eq!(
            rejection.category,
            ApplyResourceRejectionCategory::BusinessValidationFailed
        );
        assert_eq!(rejection.message, expected_message);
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
            json!({"kind": "Transform", "target": "Dataset:alice/foo"}),
        ),
        // Not a whole number of tenths of a larger unit
        (
            "t2",
            json!({"kind": "Compaction", "target": "Dataset:alice/foo", "maxSliceSize": "300MB"}),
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
            json!({"kind": "Transform", "target": "Dataset:alice/foo"}),
        )
        .await
        .unwrap()
        .expect_applied();
    let changed = json!({"kind": "Compaction", "target": "Dataset:alice/foo"});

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
            let spec = json!({"kind": "Transform", "target": reference});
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

    assert_matches!(
        state.spec(),
        TaskResourceSpec::Probe(probe)
            if probe.params.outcome.is_some() && probe.common.on_failure.is_some()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
