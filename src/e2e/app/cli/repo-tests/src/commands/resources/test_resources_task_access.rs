// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_auth_rebac::AccountToDatasetRelation;
use kamu_cli_e2e_common::{CreateDatasetResponse, KamuApiServerClient, KamuApiServerClientExt};
use kamu_cli_puppet::KamuCliPuppet;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::resources::{ResourceCtx, WatchReader};
use crate::utils::make_logged_clients;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An administrator applies a garbage collection of alice's private dataset. No
/// worker serves the kind, so the task finishes at once as rejected. The task is
/// in alice's account, and those who may read the dataset may list and read it
pub async fn test_resources_task_access_follows_its_target(anonymous: KamuApiServerClient) {
    let [alice, mut reader] = make_logged_clients(&anonymous, ["alice", "reader"]).await;
    let reader_id = reader.auth().logged_account_id();
    let harness = TaskAccessHarness::new(anonymous, alice).await;
    let dataset_id = harness.create_private_dataset("scores").await;
    harness
        .grant(&dataset_id, &reader_id, AccountToDatasetRelation::Reader)
        .await;

    let admin = &harness.admin;
    admin.apply_garbage_collection("alice/scores").await;

    let list_by_alias = ["tasks", "--target", "alice/scores", "--include-deleted"];
    let tasks = admin.list_json(&list_by_alias).await;
    let [task] = tasks.as_array().unwrap().as_slice() else {
        panic!("expected one task: {tasks:#}");
    };
    assert_eq!(task["Kind"], "GarbageCollection", "{task:#}");
    assert_eq!(task["Target"], "alice/scores", "{task:#}");
    assert_eq!(task["Status"], "Finished", "{task:#}");
    assert_eq!(task["Outcome"], "Failed", "{task:#}");
    let name = task["Name"].as_str().unwrap().to_owned();

    let did = dataset_id.to_string();
    let list_by_did = ["tasks", "--target", &did, "--include-deleted"];
    let list_by_pattern = ["tasks", "--target", "alice/sc%", "--include-deleted"];
    let list_any_type = ["%", "--target", "alice/scores", "--include-deleted"];
    let owner = harness.login("alice").await;
    let task_id = owner
        .get_one(["get", "tasks", &name, "--include-deleted"])
        .await
        .id();

    let manifest = ResourceCtx::garbage_collection_manifest("alice/scores");
    for account in ["alice", "reader"] {
        let ctx = harness.login(account).await;
        for list in [list_by_alias, list_by_did, list_by_pattern, list_any_type] {
            assert_eq!(ctx.list_names_of(&list).await, [name.as_str()], "{account}");
        }

        for selector in [task_id.clone(), format!("tasks/{task_id}")] {
            let view = ctx.get_one(["get", &selector]).await;
            assert_eq!(view.id(), task_id, "{account}");
        }
    }

    // Creating a task takes more than reading its target
    harness
        .login("reader")
        .await
        .assert_failure_with_stdin(["apply", "--stdin"], &manifest, None)
        .await;

    let stranger = harness.login("bob").await;
    stranger
        .assert_failure(
            ["list", "tasks", "--target", "alice/scores"],
            Some(&["Dataset not found: alice/scores"]),
        )
        .await;
    // By DID a dataset may be a deleted one of the caller's own
    for list in [list_by_did, list_by_pattern] {
        assert_eq!(stranger.list_names_of(&list).await, Vec::<String>::new());
    }
    for args in [vec!["get", &task_id], vec!["delete", &task_id, "--force"]] {
        stranger
            .assert_failure(args, Some(&[r"Resource with id .+ was not found"]))
            .await;
    }

    // Reading one dataset does not open the rest of its owner's account
    assert_eq!(
        TaskAccessHarness::find_tasks_of_alice(&reader, json!({})).await,
        Err("Unauthorized".to_owned())
    );
    assert_eq!(
        TaskAccessHarness::find_tasks_of_alice(
            &reader,
            json!({"targets": ["alice/scores"], "visibility": "INCLUDE_DELETED"})
        )
        .await,
        Ok(1)
    );

    check_watch_follows_access(&harness, &reader_id, &dataset_id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Whoever maintains a dataset of another account cancels its tasks. A probe
/// that shares the dataset's concurrency key keeps the task queued meanwhile
pub async fn test_resources_task_is_cancelled_by_maintainers_of_its_target(
    anonymous: KamuApiServerClient,
) {
    let [alice, mut reader, mut maintainer] =
        make_logged_clients(&anonymous, ["alice", "reader", "maintainer"]).await;
    let reader_id = reader.auth().logged_account_id();
    let maintainer_id = maintainer.auth().logged_account_id();
    let harness = TaskAccessHarness::new(anonymous, alice).await;
    let dataset_id = harness.create_private_dataset("scores").await;
    for (account_id, role) in [
        (&reader_id, AccountToDatasetRelation::Reader),
        (&maintainer_id, AccountToDatasetRelation::Maintainer),
    ] {
        harness.grant(&dataset_id, account_id, role).await;
    }

    // The key of the dataset's tasks is its resource ID, which their specs name
    harness.admin.apply_garbage_collection("alice/scores").await;
    let owner = harness.login("alice").await;
    let finished = owner
        .get_one(["get", "tasks/%", "--include-deleted"])
        .await
        .into_json();
    let key = finished["spec"]["target"]["id"].as_str().unwrap();
    harness
        .admin
        .apply_probe_with_key("blocker", "24h", key)
        .await;
    harness.admin.wait_any_running().await;

    harness
        .admin
        .apply_transform("transform", "alice/scores")
        .await;
    let task_id = owner.resource_id("tasks", "transform").await;
    let cancel = ["delete", &task_id, "--force", "--wait"];

    let stranger = harness.login("bob").await;
    stranger
        .assert_failure(cancel, Some(&[r"Resource with id .+ was not found"]))
        .await;
    let reader = harness.login("reader").await;
    reader.assert_failure(cancel, Some(&["Unauthorized"])).await;
    let task = reader.get_one(["get", &task_id]).await;
    assert_eq!(task.phase(), "Ready");

    let maintainer = harness.login("maintainer").await;
    maintainer
        .assert_success(cancel, Some(&["Deleted: Task/transform"]))
        .await;
    assert_eq!(owner.wait_outcome("transform").await, "Cancelled");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Without a server the CLI looks the target datasets up in the workspace
pub async fn test_resources_task_targets_in_local_workspace(kamu: KamuCliPuppet) {
    let ctx = ResourceCtx::Local(kamu);
    for dataset in ["scores.a", "scores.b"] {
        ctx.add_root_dataset(dataset).await;
        ctx.apply_garbage_collection(dataset).await;
    }

    for (target, expected) in [
        ("scores.a", vec!["kamu/scores.a"]),
        ("scores.%", vec!["kamu/scores.a", "kamu/scores.b"]),
        ("missing%", vec![]),
    ] {
        let tasks = ctx
            .list_json(&["tasks", "--target", target, "--include-deleted"])
            .await;
        let tasks = tasks.as_array().unwrap();
        for task in tasks {
            // No worker serves the kind, so the task ended before `apply` did
            assert_eq!(task["Phase"], "Deleted", "{task:#}");
            assert_eq!(task["Outcome"], "Failed", "{task:#}");
        }
        let mut targets = tasks
            .iter()
            .map(|task| task["Target"].as_str().unwrap())
            .collect::<Vec<_>>();
        targets.sort_unstable();
        assert_eq!(targets, expected, "{target}");
    }

    // The watch keeps to the datasets matched at the start, whatever their names
    let mut watch = WatchReader::start(
        &ctx,
        &["tasks", "--target", "scores.%", "--include-deleted"],
    );
    for _ in ["scores.a", "scores.b"] {
        watch.next_target().await;
    }
    ctx.add_root_dataset("scores.c").await;
    ctx.apply_garbage_collection("scores.c").await;
    ctx.assert_success(["rename", "scores.a", "renamed"], None)
        .await;
    ctx.apply_garbage_collection("renamed").await;
    assert_eq!(watch.next_target().await, "kamu/renamed");

    ctx.assert_failure(
        ["list", "tasks", "--target", "missing"],
        Some(&["Dataset not found: missing"]),
    )
    .await;
    ctx.assert_failure(
        ["list", "tasks", "--target", "missing%", "--watch"],
        Some(&["No dataset matches --target, so there is nothing to watch"]),
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A single-tenant server finds targets named with and without the account
pub async fn test_resources_task_targets_in_single_tenant(mut client: KamuApiServerClient) {
    let ctx = ResourceCtx::login_as_admin(&client).await;
    client.auth().login_with_password("kamu", "kamu.dev").await;

    let longest_name = "n".repeat(128);
    for dataset in ["scores", &longest_name] {
        client
            .dataset()
            .create_dataset_from_snapshot_with_visibility(
                MetadataFactory::dataset_snapshot().name(dataset).build(),
                odf::DatasetVisibility::Private,
            )
            .await;
        ctx.apply_compaction(dataset).await;
    }

    let longest_target = format!("kamu/{longest_name}");
    for (target, expected) in [
        ("scores", vec!["kamu/scores"]),
        ("kamu/scores", vec!["kamu/scores"]),
        ("sc%", vec!["kamu/scores"]),
        (&longest_name, vec![longest_target.as_str()]),
        ("%", vec![longest_target.as_str(), "kamu/scores"]),
        ("missing%", vec![]),
    ] {
        let tasks = ctx
            .list_json(&["tasks", "--target", target, "--include-deleted"])
            .await;
        let mut targets = tasks
            .as_array()
            .unwrap()
            .iter()
            .map(|task| task["Target"].as_str().unwrap())
            .collect::<Vec<_>>();
        targets.sort_unstable();
        assert_eq!(targets, expected, "{target}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The reader watches one dataset by ID and others by a pattern, and loses and
/// regains access to the first
async fn check_watch_follows_access(
    harness: &TaskAccessHarness,
    reader_id: &odf::AccountID,
    lost_dataset_id: &odf::DatasetID,
) {
    let admin = &harness.admin;
    let dataset_id = harness.create_private_dataset("totals").await;
    harness
        .grant(&dataset_id, reader_id, AccountToDatasetRelation::Reader)
        .await;

    let lost_did = lost_dataset_id.to_string();
    let ctx = harness.login("reader").await;
    let listing = [
        "tasks",
        "--target",
        &lost_did,
        "--target",
        "alice/tot%",
        "--include-deleted",
    ];
    let mut watch = WatchReader::start(&ctx, &listing);
    assert_eq!(watch.next_target().await, "alice/scores");

    harness.revoke(lost_dataset_id, reader_id).await;
    admin.apply_garbage_collection("alice/scores").await;
    admin.apply_garbage_collection("alice/totals").await;
    assert_eq!(watch.next_target().await, "alice/totals");

    // A listing also starts with a target that is lost already
    assert_eq!(ctx.list_names_of(&listing).await.len(), 1);

    harness
        .grant(lost_dataset_id, reader_id, AccountToDatasetRelation::Reader)
        .await;
    admin.apply_garbage_collection("alice/scores").await;
    watch.wait_row(|row| row["Target"] == "alice/scores").await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Private datasets of alice, shared with other accounts
struct TaskAccessHarness {
    anonymous: KamuApiServerClient,
    alice: KamuApiServerClient,
    admin: ResourceCtx,
}

impl TaskAccessHarness {
    async fn new(anonymous: KamuApiServerClient, alice: KamuApiServerClient) -> Self {
        let admin = ResourceCtx::login(&anonymous, "admin").await;
        Self {
            anonymous,
            alice,
            admin,
        }
    }

    async fn login(&self, account_name: &str) -> ResourceCtx {
        ResourceCtx::login(&self.anonymous, account_name).await
    }

    async fn create_private_dataset(&self, name: &str) -> odf::DatasetID {
        let CreateDatasetResponse { dataset_id, .. } = self
            .alice
            .dataset()
            .create_dataset_from_snapshot_with_visibility(
                MetadataFactory::dataset_snapshot().name(name).build(),
                odf::DatasetVisibility::Private,
            )
            .await;
        dataset_id
    }

    async fn grant(
        &self,
        dataset_id: &odf::DatasetID,
        account_id: &odf::AccountID,
        role: AccountToDatasetRelation,
    ) {
        self.alice
            .dataset()
            .collaboration()
            .set_role(dataset_id, account_id, role)
            .await
            .unwrap();
    }

    async fn revoke(&self, dataset_id: &odf::DatasetID, account_id: &odf::AccountID) {
        self.alice
            .dataset()
            .collaboration()
            .unset_role(dataset_id, &[account_id])
            .await
            .unwrap();
    }

    /// The number of tasks a search in alice's account finds, or its error
    async fn find_tasks_of_alice(
        client: &KamuApiServerClient,
        filter: serde_json::Value,
    ) -> Result<u64, String> {
        let mut query = filter;
        query["selectors"] = json!([{"type": {"selector": "tasks"}, "account": {"name": "alice"}}]);
        client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query ($query: SearchResourcesInput!) {
                      resources {
                        handlesBySelectors(query: $query) {
                          ... on ResourceHandleConnection {
                            totalCount
                          }
                        }
                      }
                    }
                    "#
                ),
                Some(json!({"query": query})),
            )
            .await
            .map(|data| {
                data["resources"]["handlesBySelectors"]["totalCount"]
                    .as_u64()
                    .unwrap()
            })
            .map_err(|errors| errors[0].message.clone())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
