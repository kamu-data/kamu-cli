// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_auth_rebac::AccountToDatasetRelation;
use kamu_cli_e2e_common::{
    CreateDatasetResponse,
    DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT_STR,
    DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_1,
    DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2,
    DATASET_ROOT_PLAYER_SCORES_SNAPSHOT,
    KamuApiServerClient,
    KamuApiServerClientExt,
    RequestBody,
};
use kamu_cli_puppet::KamuCliPuppet;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::resources::{ResourceCtx, WatchReader};
use crate::utils::make_logged_clients;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An administrator applies a garbage collection of alice's private dataset. No
/// worker serves the kind, so the task finishes at once as rejected. The task is
/// in alice's account: those who may read the dataset read it, and those who
/// maintain the dataset also list it, as only they may see its syncs
pub async fn test_resources_task_access_follows_its_target(anonymous: KamuApiServerClient) {
    let [alice, mut reader, mut maintainer] =
        make_logged_clients(&anonymous, ["alice", "reader", "maintainer"]).await;
    let reader_id = reader.auth().logged_account_id();
    let maintainer_id = maintainer.auth().logged_account_id();
    let harness = TaskAccessHarness::new(anonymous, alice).await;
    let dataset_id = harness.create_private_dataset("scores").await;
    for (account_id, relation) in [
        (&reader_id, AccountToDatasetRelation::Reader),
        (&maintainer_id, AccountToDatasetRelation::Maintainer),
    ] {
        harness.grant(&dataset_id, account_id, relation).await;
    }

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
    for account in ["alice", "maintainer", "reader"] {
        let ctx = harness.login(account).await;
        if account == "reader" {
            ctx.assert_failure(["list", "tasks", "--target", "alice/scores"], None)
                .await;
        } else {
            for list in [list_by_alias, list_by_did, list_by_pattern, list_any_type] {
                assert_eq!(ctx.list_names_of(&list).await, [name.as_str()], "{account}");
            }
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
    let by_target = json!({"targets": ["alice/scores"], "visibility": "INCLUDE_DELETED"});
    assert_eq!(
        TaskAccessHarness::find_tasks_of_alice(&reader, by_target.clone()).await,
        Err("Unauthorized".to_owned())
    );
    assert_eq!(
        TaskAccessHarness::find_tasks_of_alice(&maintainer, by_target).await,
        Ok(1)
    );

    check_watch_follows_access(&harness, &maintainer_id, &dataset_id).await;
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
    harness.block_tasks_of(&owner, "%").await;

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

/// A maintainer runs a task on a dataset of another account. The next one waits
/// behind a probe that shares its concurrency key, and the maintainer loses
/// the role before it starts
pub async fn test_resources_task_runs_with_permissions_of_its_creator(
    anonymous: KamuApiServerClient,
) {
    let [alice, mut maintainer] = make_logged_clients(&anonymous, ["alice", "maintainer"]).await;
    let maintainer_id = maintainer.auth().logged_account_id();
    let harness = TaskAccessHarness::new(anonymous, alice).await;
    let dataset_id = harness.create_private_dataset("scores").await;
    harness
        .grant(
            &dataset_id,
            &maintainer_id,
            AccountToDatasetRelation::Maintainer,
        )
        .await;
    let owner = harness.login("alice").await;
    let maintainer = harness.login("maintainer").await;

    maintainer
        .apply_reset("allowed", "alice/scores", None, None)
        .await;
    assert_eq!(owner.wait_outcome("allowed").await, "Success");

    harness.block_tasks_of(&owner, "allowed").await;
    maintainer.apply_transform("denied", "alice/scores").await;
    harness.revoke(&dataset_id, &maintainer_id).await;
    harness
        .admin
        .assert_success(["delete", "tasks/blocker", "--force"], None)
        .await;

    TaskAccessHarness::assert_denied(&owner.wait_full_outcome("denied").await, &dataset_id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Bob's flow reads a private dataset of alice, and bob loses access to it. An
/// administrator triggers the flow, whose task still runs as bob
pub async fn test_resources_transform_flow_stops_reading_a_lost_input(
    anonymous: KamuApiServerClient,
) {
    let (harness, input_id) = TaskAccessHarness::with_transform_flow_of_lost_input(anonymous).await;

    let bob = harness.login("bob").await;
    bob.assert_dataset_tasks("bob/leaderboard", "Transform", &["Success", "Failed"])
        .await;
    let failed = bob.name_of_failed_task_of("bob/leaderboard").await;
    TaskAccessHarness::assert_denied(&bob.wait_full_outcome(&failed).await, &input_id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `executionIdentity: LogOnly` the flow of
/// [`test_resources_transform_flow_stops_reading_a_lost_input`] reads on, and
/// the denial is counted
pub async fn test_resources_transform_flow_reads_a_lost_input_in_log_only(
    anonymous: KamuApiServerClient,
) {
    let (harness, _) = TaskAccessHarness::with_transform_flow_of_lost_input(anonymous).await;

    let bob = harness.login("bob").await;
    bob.assert_dataset_tasks("bob/leaderboard", "Transform", &["Success", "Success"])
        .await;
    harness
        .anonymous
        .system()
        .wait_for_metrics_containing(
            r#"task_worker_denials_total{kind="Transform",mode="log_only"}"#,
        )
        .await;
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
        ctx.apply_garbage_collection(dataset).await;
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

/// The maintainer watches one dataset by ID and others by a pattern, and loses
/// and regains access to the first
async fn check_watch_follows_access(
    harness: &TaskAccessHarness,
    maintainer_id: &odf::AccountID,
    lost_dataset_id: &odf::DatasetID,
) {
    let admin = &harness.admin;
    let dataset_id = harness.create_private_dataset("totals").await;
    harness
        .grant(
            &dataset_id,
            maintainer_id,
            AccountToDatasetRelation::Maintainer,
        )
        .await;

    let lost_did = lost_dataset_id.to_string();
    let ctx = harness.login("maintainer").await;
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

    harness.revoke(lost_dataset_id, maintainer_id).await;
    admin.apply_garbage_collection("alice/scores").await;
    admin.apply_garbage_collection("alice/totals").await;
    assert_eq!(watch.next_target().await, "alice/totals");

    // A listing also starts with a target that is lost already
    assert_eq!(ctx.list_names_of(&listing).await.len(), 1);

    harness
        .grant(
            lost_dataset_id,
            maintainer_id,
            AccountToDatasetRelation::Maintainer,
        )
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

    /// Keeps the next tasks of the target of the finished task `task_name`
    /// queued, behind a running probe that shares their concurrency key: the
    /// target's resource ID
    async fn block_tasks_of(&self, owner: &ResourceCtx, task_name: &str) {
        let task = owner
            .get_one(["get", &format!("tasks/{task_name}"), "--include-deleted"])
            .await
            .into_json();
        let key = task["spec"]["target"]["id"].as_str().unwrap();
        self.admin.apply_probe_with_key("blocker", "24h", key).await;
        self.admin.wait_any_running().await;
    }

    /// Bob's `leaderboard`, transformed once from alice's private
    /// `player-scores`, and once more after bob lost the right to read them and
    /// they got new data. Returns the ID of the input too
    async fn with_transform_flow_of_lost_input(
        anonymous: KamuApiServerClient,
    ) -> (Self, odf::DatasetID) {
        let [alice, mut bob, admin] =
            make_logged_clients(&anonymous, ["alice", "bob", "admin"]).await;
        let bob_id = bob.auth().logged_account_id();
        let harness = Self::new(anonymous, alice).await;

        let input = harness
            .alice
            .dataset()
            .create_dataset_with_visibility(
                &DATASET_ROOT_PLAYER_SCORES_SNAPSHOT,
                odf::DatasetVisibility::Private,
            )
            .await;
        let input_id = input.dataset_id;
        harness
            .grant(&input_id, &bob_id, AccountToDatasetRelation::Reader)
            .await;
        let leaderboard = DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT_STR
            .replace("player-scores", "alice/player-scores")
            .escape_default()
            .to_string();
        let leaderboard_id = bob.dataset().create_dataset(&leaderboard).await.dataset_id;

        for (data, is_revoked) in [
            (DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_1, false),
            (DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2, true),
        ] {
            harness
                .alice
                .dataset()
                .ingest_data(&input.dataset_alias, RequestBody::NdJson(data.into()))
                .await;
            if is_revoked {
                harness.revoke(&input_id, &bob_id).await;
            }
            admin.flow().run_transform(&leaderboard_id).await;
        }

        (harness, input_id)
    }

    /// The task failed because it may not use the dataset, and names it by its
    /// ID only
    fn assert_denied(outcome: &serde_json::Value, dataset_id: &odf::DatasetID) {
        assert_eq!(
            *outcome,
            json!({
                "kind": "Failed",
                "message": "A dataset that the task needs does not exist, or the task may not \
                            use it",
                "recoverable": false,
                "error": {
                    "kind": "ExecutionDenied",
                    "dataset": {"did": dataset_id.to_string()},
                },
            })
        );
    }

    async fn login(&self, account_name: &str) -> ResourceCtx {
        ResourceCtx::login(&self.anonymous, account_name).await
    }

    async fn create_private_dataset(&self, name: &str) -> odf::DatasetID {
        let CreateDatasetResponse { dataset_id, .. } = self
            .alice
            .dataset()
            .create_dataset_from_snapshot_with_visibility(
                MetadataFactory::dataset_snapshot()
                    .name(name)
                    .push_event(MetadataFactory::set_info().description(name).build())
                    .build(),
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
