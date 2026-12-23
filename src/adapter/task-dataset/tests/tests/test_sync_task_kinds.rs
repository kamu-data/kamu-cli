// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_adapter_task_dataset::{
    SyncAddressConfig,
    SyncFromTaskKind,
    SyncToTaskKind,
    register_worker_dependencies,
};
use kamu_resources::{
    ApplyResourceOutcome,
    ApplyResourceRejectionCategory,
    DeclarativeResourceState,
};
use kamu_task_system::{TaskResourceSpec, TypedTaskKind};
use kamu_task_system_services::testing::{BaseTaskServiceHarness, BaseTaskServiceHarnessOpts};
use pretty_assertions::{assert_eq, assert_matches};
use serde_json::{Value, json};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_sync_credentials_are_stored_as_handles_and_reapplied_unchanged() {
    let harness = SyncTaskKindHarness::new().await;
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

        assert_eq!(state.spec().target(), Some(&dataset));
        assert_matches!(
            SyncSpec::stored_auth(state.spec()),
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

#[tokio::test]
async fn test_sync_tasks_take_odf_spellings_and_reapply_with_written_defaults_unchanged() {
    let harness = SyncTaskKindHarness::new().await;
    harness.add_dataset("alice", "foo").await;
    let url = "odf+https://node.example.com/acme/foo";

    for (name, spec, defaults) in [
        (
            "pull",
            SyncSpec::pull(url, None),
            json!({"kind": "syncfrom", "force": false}),
        ),
        (
            "push",
            SyncSpec::push(url, None),
            json!({"kind": "syncTo", "force": false, "createIfNotExists": true}),
        ),
    ] {
        let mut with_defaults = spec.clone();
        with_defaults
            .as_object_mut()
            .unwrap()
            .extend(defaults.as_object().unwrap().clone());

        let applied = harness
            .apply_task("alice", None, Some(name), with_defaults)
            .await
            .unwrap()
            .expect_applied();
        assert_eq!(applied.state.spec().kind(), spec["kind"], "{name}");

        let reapplied = harness
            .apply_task("alice", None, Some(name), spec)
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

    let harness = SyncTaskKindHarness::new().await;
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
            SyncSpec::pull(
                "https://example.com/foo/",
                Some(json!({
                    "kind": "Bearer",
                    "token": {
                        "type": "SecretSet",
                        "name": "remotes",
                        "path": "TOKEN",
                        "account": {"name": "bob"},
                    },
                })),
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

#[tokio::test]
async fn test_an_administrator_may_sync_with_addresses_of_this_node() {
    let harness = SyncTaskKindHarness::new().await;
    harness.add_dataset("alice", "foo").await;

    for spec in [
        SyncSpec::pull("file:///var/lib/kamu/foo/", None),
        SyncSpec::push("file:///var/lib/kamu/foo/", None),
        SyncSpec::push("odf+http://127.0.0.1:8080/acme/foo", None),
    ] {
        let kind = spec["kind"].clone();
        let state = harness.apply_task_as_admin(SyncSpec::of_alice(spec)).await;
        assert_eq!(json!(state.spec().kind()), kind);
    }

    // An IPNS push publishes under a key of the node
    let decision = harness
        .apply_task(
            BaseTaskServiceHarness::ADMIN,
            None,
            None,
            SyncSpec::of_alice(SyncSpec::push("ipns://k51/", None)),
        )
        .await
        .unwrap();
    assert_eq!(
        BaseTaskServiceHarness::expect_rejected(decision).message,
        "a task cannot push to a 'ipns' URL"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Applies tasks with the plug-ins of this crate's kinds
#[oop::extend(BaseTaskServiceHarness, base)]
struct SyncTaskKindHarness {
    base: BaseTaskServiceHarness,
}

impl SyncTaskKindHarness {
    async fn new() -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            register_workers: Some(|b| {
                register_worker_dependencies(b);
                b.add_value(SyncAddressConfig::default());
            }),
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        Self { base }
    }
}

/// Manifests of sync tasks of the actor's dataset `foo`, and what apply stores
/// of them
struct SyncSpec;

impl SyncSpec {
    fn pull(url: &str, maybe_auth: Option<Value>) -> Value {
        Self::spec(SyncFromTaskKind::KIND, "source", url, maybe_auth)
    }

    fn push(url: &str, maybe_auth: Option<Value>) -> Value {
        Self::spec(SyncToTaskKind::KIND, "destination", url, maybe_auth)
    }

    fn spec(kind: &str, endpoint_field: &str, url: &str, maybe_auth: Option<Value>) -> Value {
        let mut endpoint = json!({"url": url});
        if let Some(auth) = maybe_auth {
            endpoint["auth"] = auth;
        }
        let mut spec = json!({"kind": kind, "target": {"name": "foo"}});
        spec[endpoint_field] = endpoint;
        spec
    }

    /// `spec` of alice's dataset, for an actor other than alice
    fn of_alice(mut spec: Value) -> Value {
        spec["target"] = json!("Dataset:alice/foo");
        spec
    }

    fn bearer(secret_set: &str) -> Value {
        json!({"kind": "Bearer", "token": {"type": "SecretSet", "name": secret_set, "path": "TOKEN"}})
    }

    /// The credentials a stored sync task names
    fn stored_auth(spec: &TaskResourceSpec) -> Option<odf::metadata::tasks::SyncAuth> {
        match spec.kind() {
            SyncFromTaskKind::KIND => SyncFromTaskKind::read(spec).unwrap().source.auth,
            SyncToTaskKind::KIND => SyncToTaskKind::read(spec).unwrap().destination.auth,
            kind => panic!("Not a sync task: {kind}"),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
