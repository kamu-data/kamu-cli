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

#[tokio::test]
async fn test_sync_credentials_are_stored_as_handles_and_reapplied_unchanged() {
    let harness = BaseTaskServiceHarness::new().await;
    let dataset = harness.add_dataset("alice", "foo").await;
    let secrets_id = harness
        .add_secret_set("alice", "remotes", [("TOKEN", "s3cr3t")])
        .await;
    let url = "odf+https://node.example.com/acme/foo";

    for (name, spec) in [
        (
            "pull",
            SyncSpec::pull(url, Some(SyncSpec::bearer("remotes"))),
        ),
        (
            "push",
            SyncSpec::push(url, Some(SyncSpec::bearer("remotes"))),
        ),
    ] {
        let state = harness
            .apply_task("alice", None, Some(name), spec)
            .await
            .unwrap()
            .expect_applied()
            .state;

        let (target, endpoint) = SyncSpec::stored_endpoint(state.spec());
        assert_eq!(target, Some(&dataset));
        assert_matches!(
            &endpoint.auth,
            Some(odf::metadata::tasks::SyncAuth::Bearer(bearer))
                if bearer.token.id == secrets_id
                    && bearer.token.account == dataset.account
                    && bearer.token.path.as_deref() == Some("TOKEN")
        );

        let stored_json = serde_json::to_value(state.spec()).unwrap();
        let reapplied = harness
            .apply_task("alice", None, Some(name), stored_json)
            .await
            .unwrap()
            .expect_applied();
        assert_eq!(reapplied.outcome, ApplyResourceOutcome::Untouched, "{name}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_sources_a_maintainer_may_not_use_are_rejected() {
    use ApplyResourceRejectionCategory as C;

    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;
    harness.add_dataset("bob", "foo").await;
    harness
        .add_secret_set("alice", "remotes", [("TOKEN", "of-alice")])
        .await;
    harness
        .add_secret_set("bob", "remotes", [("TOKEN", "of-bob")])
        .await;
    let bob_task = harness
        .apply_task(
            "bob",
            None,
            None,
            SyncSpec::pull(
                "https://example.com/foo/",
                Some(SyncSpec::bearer("remotes")),
            ),
        )
        .await
        .unwrap()
        .expect_applied()
        .state;
    let mut with_handle_of_bob = serde_json::to_value(bob_task.spec()).unwrap();
    with_handle_of_bob["target"] = json!("Dataset:alice/foo");

    for (spec, category, expected_message) in [
        (
            SyncSpec::pull("file:///var/lib/kamu/foo/", None),
            C::BusinessValidationFailed,
            "a 'file' URL may reach what only the node may use",
        ),
        (
            SyncSpec::push("file:///var/lib/kamu/foo/", None),
            C::BusinessValidationFailed,
            "a 'file' URL may reach what only the node may use",
        ),
        (
            SyncSpec::pull("https://user:pass@example.com/foo/", None),
            C::BusinessValidationFailed,
            "the URL of a remote dataset must not hold",
        ),
        (
            SyncSpec::pull("s3://bucket/foo/", Some(SyncSpec::bearer("remotes"))),
            C::BusinessValidationFailed,
            "credentials of kind 'Bearer' cannot be used with a 's3' URL",
        ),
        (
            SyncSpec::pull(
                "https://example.com/foo/",
                Some(
                    json!({"kind": "Bearer", "token": {"type": "SecretSet", "name": "remotes", "path": "TOKEN", "account": {"name": "bob"}}}),
                ),
            ),
            C::ReferencedObjectMissing,
            "SecretSet 'remotes' not found",
        ),
        (
            with_handle_of_bob,
            C::ReferencedObjectMissing,
            "SecretSet '",
        ),
        (
            SyncSpec::pull("http://169.254.169.254/latest/", None),
            C::BusinessValidationFailed,
            "169.254.169.254 is not a public address",
        ),
        (
            SyncSpec::push("odf+http://127.0.0.1:8080/acme/foo", None),
            C::BusinessValidationFailed,
            "127.0.0.1 is not a public address",
        ),
    ] {
        let decision = harness.apply_task("alice", None, None, spec).await.unwrap();

        let rejection = BaseTaskServiceHarness::expect_rejected(decision);
        assert_eq!(rejection.category, category, "{expected_message}");
        assert!(
            rejection.message.starts_with(expected_message),
            "{}",
            rejection.message
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_an_administrator_may_sync_with_addresses_of_this_node() {
    let harness = BaseTaskServiceHarness::new().await;
    harness.add_dataset("alice", "foo").await;

    for mut spec in [
        SyncSpec::pull("file:///var/lib/kamu/foo/", None),
        SyncSpec::push("file:///var/lib/kamu/foo/", None),
        SyncSpec::push("odf+http://127.0.0.1:8080/acme/foo", None),
    ] {
        spec["target"] = json!("Dataset:alice/foo");
        let state = harness.apply_task_as_admin(spec).await;

        assert_matches!(
            state.spec(),
            TaskResourceSpec::Odf(
                odf::metadata::tasks::TaskSpec::SyncFrom(_)
                    | odf::metadata::tasks::TaskSpec::SyncTo(_)
            )
        );
    }

    // An IPNS push publishes under a key of the node
    let mut spec = SyncSpec::push("ipns://k51/", None);
    spec["target"] = json!("Dataset:alice/foo");
    let decision = harness.apply_task(ADMIN, None, None, spec).await.unwrap();
    assert_eq!(
        BaseTaskServiceHarness::expect_rejected(decision).message,
        "a task cannot push to a 'ipns' URL"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Helpers
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Manifests of sync tasks of the actor's dataset `foo`, and what apply stores
/// of them
struct SyncSpec;

impl SyncSpec {
    fn pull(url: &str, maybe_auth: Option<serde_json::Value>) -> serde_json::Value {
        BaseTaskServiceHarness::sync_from_spec(json!({"name": "foo"}), url, maybe_auth)
    }

    fn push(url: &str, maybe_auth: Option<serde_json::Value>) -> serde_json::Value {
        BaseTaskServiceHarness::sync_to_spec(json!({"name": "foo"}), url, maybe_auth)
    }

    fn bearer(secret_set: &str) -> serde_json::Value {
        json!({"kind": "Bearer", "token": {"type": "SecretSet", "name": secret_set, "path": "TOKEN"}})
    }

    /// The target and the remote endpoint of a stored sync task
    fn stored_endpoint(
        spec: &TaskResourceSpec,
    ) -> (
        Option<&odf::metadata::datasets::DatasetHandle>,
        &odf::metadata::tasks::SyncEndpoint,
    ) {
        let (endpoint, _) = spec
            .sync_endpoint()
            .unwrap_or_else(|| panic!("Not a sync task: {spec:?}"));
        (spec.target(), endpoint)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
