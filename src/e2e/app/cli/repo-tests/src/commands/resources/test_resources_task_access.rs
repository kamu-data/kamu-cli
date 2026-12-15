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
use serde_json::json;

use crate::resources::ResourceCtx;
use crate::utils::{generate_password, make_logged_client, make_logged_clients};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An administrator compacts alice's private dataset. No worker serves the
/// kind, so the task finishes at once as rejected. The task is in alice's
/// account, and those who may read the dataset may list and read it
pub async fn test_resources_task_access_follows_its_target(anonymous: KamuApiServerClient) {
    let [alice, mut reader, mut maintainer] =
        make_logged_clients(&anonymous, ["alice", "reader", "maintainer"]).await;
    let CreateDatasetResponse { dataset_id, .. } = alice
        .dataset()
        .create_dataset_from_snapshot_with_visibility(
            MetadataFactory::dataset_snapshot().name("scores").build(),
            odf::DatasetVisibility::Private,
        )
        .await;
    for (account, role) in [
        (&mut reader, AccountToDatasetRelation::Reader),
        (&mut maintainer, AccountToDatasetRelation::Maintainer),
    ] {
        let account_id = account.auth().logged_account_id();
        let collaboration = alice.dataset();
        collaboration
            .collaboration()
            .set_role(&dataset_id, &account_id, role)
            .await
            .unwrap();
    }

    let manifest = indoc::indoc!(
        r#"
        $schema: https://opendatafabric.org/schemas/tasks/v1alpha1/Task
        headers: {}
        spec:
          kind: Compaction
          target: Dataset:alice/scores
        "#
    );

    let admin = login(&anonymous, "admin").await;
    admin
        .assert_success_with_stdin(["apply", "--stdin"], manifest, None)
        .await;

    let list_by_alias = ["tasks", "--target", "alice/scores", "--include-deleted"];
    let tasks = admin.list_json(&list_by_alias).await;
    let [task] = tasks.as_array().unwrap().as_slice() else {
        panic!("expected one task: {tasks:#}");
    };
    assert_eq!(task["Kind"], "Compaction", "{task:#}");
    assert_eq!(task["Target"], "alice/scores", "{task:#}");
    assert_eq!(task["Status"], "Finished", "{task:#}");
    assert_eq!(task["Outcome"], "Failed", "{task:#}");
    let name = task["Name"].as_str().unwrap().to_owned();

    let did = dataset_id.to_string();
    let list_by_did = ["tasks", "--target", &did, "--include-deleted"];
    let list_by_pattern = ["tasks", "--target", "alice/sc%", "--include-deleted"];
    let list_any_type = ["%", "--target", "alice/scores", "--include-deleted"];
    let owner = login(&anonymous, "alice").await;
    let task_id = owner
        .get_one(["get", "tasks", &name, "--include-deleted"])
        .await
        .id();

    for account in ["alice", "reader", "maintainer"] {
        let ctx = login(&anonymous, account).await;
        for list in [list_by_alias, list_by_did, list_by_pattern, list_any_type] {
            assert_eq!(ctx.list_names_of(&list).await, [name.as_str()], "{account}");
        }

        for selector in [task_id.clone(), format!("tasks/{task_id}")] {
            let view = ctx.get_one(["get", &selector]).await;
            assert_eq!(view.id(), task_id, "{account}");
        }

        // Only an administrator creates tasks
        ctx.assert_failure_with_stdin(["apply", "--stdin"], manifest, None)
            .await;
    }

    let stranger = login(&anonymous, "bob").await;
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
    let mut reader = make_logged_client(&anonymous, "reader").await;
    assert_eq!(
        find_tasks_of_alice(&reader, json!({})).await,
        Err("Unauthorized".to_owned())
    );
    assert_eq!(
        find_tasks_of_alice(
            &reader,
            json!({"targets": ["alice/scores"], "visibility": "INCLUDE_DELETED"})
        )
        .await,
        Ok(1)
    );

    let reader_id = reader.auth().logged_account_id();
    check_watch_follows_access(&anonymous, &alice, &reader_id, &admin, &dataset_id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Without a server the CLI looks the target datasets up in the workspace
pub async fn test_resources_task_targets_in_local_workspace(kamu: KamuCliPuppet) {
    let ctx = ResourceCtx::Local(kamu);
    for dataset in ["scores.a", "scores.b"] {
        add_root_dataset(&ctx, dataset).await;
        apply_compaction(&ctx, dataset).await;
    }

    for (target, expected) in [
        ("scores.a", vec!["kamu/scores.a"]),
        ("scores.%", vec!["kamu/scores.a", "kamu/scores.b"]),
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

    add_root_dataset(&ctx, "renamed").await;
    apply_compaction(&ctx, "renamed").await;
    add_root_dataset(&ctx, "lost").await;

    let mut watch = ctx.kamu().spawn([
        "list",
        "tasks",
        "--target",
        "scores.%",
        "--target",
        "lost",
        "--include-deleted",
        "--watch",
    ]);
    let mut next_target = async || {
        let line = watch.next_line().await.expect("the watch has ended");
        serde_json::from_str::<serde_json::Value>(&line).unwrap()["Target"].clone()
    };
    for _ in ["scores.a", "scores.b"] {
        next_target().await;
    }
    // Each reading looks the datasets up again, and goes on without a lost one
    ctx.assert_success(["rename", "lost", "found"], None).await;
    for dataset in ["other", "scores.c"] {
        add_root_dataset(&ctx, dataset).await;
        apply_compaction(&ctx, dataset).await;
    }
    assert_eq!(next_target().await, "kamu/scores.c");
    // The task is older than the last change seen, and shows the name given to it
    ctx.assert_success(["rename", "renamed", "scores.d"], None)
        .await;
    assert_eq!(next_target().await, "kamu/renamed");

    ctx.assert_failure(
        ["list", "tasks", "--target", "missing"],
        Some(&["Dataset not found: missing"]),
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The reader watches one dataset by ID and others by a pattern, loses the
/// first and gets access to another
async fn check_watch_follows_access(
    anonymous: &KamuApiServerClient,
    alice: &KamuApiServerClient,
    reader_id: &odf::AccountID,
    admin: &ResourceCtx,
    lost_dataset_id: &odf::DatasetID,
) {
    let CreateDatasetResponse { dataset_id, .. } = alice
        .dataset()
        .create_dataset_from_snapshot_with_visibility(
            MetadataFactory::dataset_snapshot().name("totals").build(),
            odf::DatasetVisibility::Private,
        )
        .await;
    apply_compaction(admin, "alice/totals").await;

    let lost_did = lost_dataset_id.to_string();
    let ctx = login(anonymous, "reader").await;
    let watch_args = [
        "list",
        "tasks",
        "--target",
        &lost_did,
        "--target",
        "alice/tot%",
        "--include-deleted",
        "--watch",
    ];
    let mut watch = ctx.kamu().spawn(watch_args);
    let mut next_target = async || {
        let line = watch.next_line().await.expect("the watch has ended");
        serde_json::from_str::<serde_json::Value>(&line).unwrap()["Target"].clone()
    };
    assert_eq!(next_target().await, "alice/scores");

    let datasets = alice.dataset();
    let collaboration = datasets.collaboration();
    collaboration
        .unset_role(lost_dataset_id, &[reader_id])
        .await
        .unwrap();
    apply_compaction(admin, "alice/scores").await;
    collaboration
        .set_role(&dataset_id, reader_id, AccountToDatasetRelation::Reader)
        .await
        .unwrap();
    assert_eq!(next_target().await, "alice/totals");
    apply_compaction(admin, "alice/totals").await;
    assert_eq!(next_target().await, "alice/totals");

    // A listing, and so a watch, also starts with a target that is lost already
    let tasks = ctx
        .list_json(&[
            "tasks",
            "--target",
            &lost_did,
            "--target",
            "alice/tot%",
            "--include-deleted",
        ])
        .await;
    assert_eq!(tasks.as_array().unwrap().len(), 2, "{tasks:#}");
    let mut late_watch = ctx.kamu().spawn(watch_args);
    for _ in 0..2 {
        let line = late_watch.next_line().await.expect("the watch has ended");
        assert!(line.contains("alice/totals"), "{line}");
    }
    ctx.assert_failure(
        ["list", "tasks", "--target", "alice/scores", "--watch"],
        Some(&["Dataset not found: alice/scores"]),
    )
    .await;

    collaboration
        .set_role(lost_dataset_id, reader_id, AccountToDatasetRelation::Reader)
        .await
        .unwrap();
    assert_eq!(next_target().await, "alice/scores");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn login(anonymous: &KamuApiServerClient, account_name: &str) -> ResourceCtx {
    let mut client = anonymous.clone();
    let token = client
        .auth()
        .login_with_password(account_name, &generate_password(&account_name))
        .await;
    ResourceCtx::remote_from_server_with_token(&client, ResourceCtx::DEFAULT_REMOTE_CONTEXT, &token)
        .await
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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn add_root_dataset(ctx: &ResourceCtx, dataset: &str) {
    let snapshot = indoc::formatdoc!(
        r#"
        kind: DatasetSnapshot
        version: 1
        content:
          name: {dataset}
          kind: Root
          metadata: []
        "#
    );
    ctx.assert_success_with_stdin(["add", "--stdin"], &snapshot, None)
        .await;
}

async fn apply_compaction(ctx: &ResourceCtx, dataset: &str) {
    let manifest = indoc::formatdoc!(
        r#"
        $schema: https://opendatafabric.org/schemas/tasks/v1alpha1/Task
        headers: {{}}
        spec:
          kind: Compaction
          target: Dataset:{dataset}
        "#
    );
    ctx.assert_success_with_stdin(["apply", "--stdin"], &manifest, None)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
