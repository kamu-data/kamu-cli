// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fs::{read_dir, remove_file, write};

use kamu_cli_e2e_common::{
    CreateDatasetResponse,
    DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2,
    KamuApiServerClient,
    KamuApiServerClientExt,
    RequestBody,
    city_population_root_snapshot,
};
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::resources::{ResourceCtx, WatchReader};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Two tasks from one manifest without a name, followed and cancelled with the
/// generic resource commands
pub async fn test_resources_task_followed_through_cli(client: KamuApiServerClient) {
    let ctx = ResourceCtx::login_as_admin(&client).await;
    let manifest = indoc::formatdoc!(
        r#"
        $schema: {task_schema}
        headers: {{}}
        spec:
          kind: {probe_kind}
          duration: 24h
        "#,
        task_schema = ResourceCtx::TASK_SCHEMA,
        probe_kind = ResourceCtx::PROBE_KIND,
    );

    ctx.assert_success_with_stdin(
        ["apply", "--stdin", "--dry-run"],
        &manifest,
        Some(&[r"name is generated on apply"]),
    )
    .await;
    for _ in 0..2 {
        ctx.assert_success_with_stdin(
            ["apply", "--stdin"],
            &manifest,
            Some(&[r"Created: STDIN -> Task/task-.+"]),
        )
        .await;
    }
    let names = ctx.list_names("tasks").await;
    assert_eq!(names.len(), 2);

    // One worker runs one probe at a time
    let row = ctx.wait_any_running().await;
    let running = row["Name"].as_str().unwrap();
    let queued = names.iter().find(|name| *name != running).unwrap();
    assert_eq!(row["Kind"], "Probe", "{row:#}");
    assert_eq!(row["Target"], serde_json::Value::Null, "{row:#}");
    assert_eq!(row["Outcome"], serde_json::Value::Null, "{row:#}");
    assert!(row["Created"].is_string(), "{row:#}");
    assert_eq!(row["Finished"], serde_json::Value::Null, "{row:#}");

    // What a task does never changes
    let changed = indoc::formatdoc!(
        r#"
        $schema: {task_schema}
        headers:
          name: {running}
        spec:
          kind: {probe_kind}
          duration: 1h
        "#,
        task_schema = ResourceCtx::TASK_SCHEMA,
        probe_kind = ResourceCtx::PROBE_KIND,
    );
    ctx.assert_failure_with_stdin(
        ["apply", "--stdin"],
        &changed,
        Some(&["Spec cannot be changed: it is immutable"]),
    )
    .await;

    let running_selector = format!("tasks/{running}");
    let yaml = ctx.stdout(["get", &running_selector]).await;
    assert!(yaml.contains("TaskStatus: Running"), "{yaml}");

    ctx.assert_failure(
        [
            "delete",
            "tasks",
            queued,
            "--force",
            "--wait",
            "--timeout",
            "0s",
        ],
        Some(&[&format!("Still being deleted after .+: Task/{queued}")]),
    )
    .await;
    ctx.assert_success(
        ["delete", &running_selector, "--force", "--wait"],
        Some(&[
            &format!("Deleting: Task/{running}"),
            &format!("Deleted: Task/{running}"),
            r"Summary 1 item\(s\): 1 deleted, 0 ignored, 0 failed",
        ]),
    )
    .await;

    for name in &names {
        assert_eq!(ctx.wait_outcome(name).await, "Cancelled", "{name}");
    }
    assert_eq!(ctx.list_names("tasks").await, Vec::<String>::new());
    assert_eq!(
        ctx.list_names_of(&["tasks", "--include-deleted"]).await,
        names
    );

    ctx.apply_probe("last", "0s").await;
    assert_eq!(ctx.wait_outcome("last").await, "Success");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A listing follows a task from its creation to its outcome, and a `get` of
/// another one ends with its deletion
pub async fn test_resources_task_watched_on_api_server(client: KamuApiServerClient) {
    let ctx = ResourceCtx::login_as_admin(&client).await;
    ctx.apply_probe("long", "24h").await;
    ctx.wait_any_running().await;

    let mut list = WatchReader::start(&ctx, &["tasks"]);
    list.wait_row(|row| row["Name"] == "long").await;

    let mut get = ctx
        .kamu()
        .spawn(["get", "tasks/long", "--watch", "-o", "json"]);
    let first = get.next_json().await;
    assert_eq!(first["status"]["phase"], "Ready", "{first:#}");

    // Waits for the key of the first one, then ends at once
    ctx.apply_probe("short", "0s").await;
    list.wait_row(|row| row["Name"] == "short" && row["Status"] == "Queued")
        .await;
    ctx.stdout(["--yes", "delete", "tasks/long"]).await;

    let is_finished = |name: &'static str| {
        move |row: &serde_json::Value| row["Name"] == name && row["Status"] == "Finished"
    };
    let row = list.wait_row(is_finished("long")).await;
    assert_eq!(row["Outcome"], "Cancelled", "{row:#}");
    let row = list.wait_row(is_finished("short")).await;
    assert_eq!(row["Outcome"], "Success", "{row:#}");

    let last = get.finish_json().await;
    assert_eq!(last["status"]["phase"], "Deleted", "{last:#}");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An administrator transforms a derivative with its real engine: the task
/// tells what it committed, and the next one finds nothing to do
pub async fn test_resources_transform_task_commits_new_data(mut client: KamuApiServerClient) {
    client.auth().login_as_kamu().await;
    client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let CreateDatasetResponse {
        dataset_id,
        dataset_alias,
    } = client.dataset().create_leaderboard().await;
    let old_head = client.odf_transfer().head(&dataset_alias).await;

    let ctx = ResourceCtx::login_as_admin(&client).await;
    ctx.apply_transform("first", "leaderboard").await;
    let outcome = ctx.wait_full_outcome("first").await;

    assert_eq!(outcome["kind"], "Success", "{outcome:#}");
    let new_head = client.odf_transfer().head(&dataset_alias).await;
    let result = &outcome["result"];
    assert_eq!(result["kind"], "TransformResult", "{outcome:#}");
    assert_eq!(result["oldBlockHash"], old_head.to_string(), "{outcome:#}");
    assert_eq!(result["newBlockHash"], new_head.to_string(), "{outcome:#}");
    assert_eq!(result["numRecords"], 2, "{outcome:#}");

    let data = client.dataset().tail_data(&dataset_id).await;
    let rows: Vec<_> = data.lines().skip(1).collect();
    assert_eq!(rows.len(), 2, "{data}");
    assert!(rows[0].contains("Alice"), "{data}");
    assert!(rows[1].contains("Bob"), "{data}");

    ctx.apply_transform("second", "leaderboard").await;
    assert_eq!(ctx.wait_outcome("second").await, "NoOp");
    assert_eq!(client.odf_transfer().head(&dataset_alias).await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An administrator ingests a root dataset from its polling source: the task
/// tells what it committed, and the next one finds nothing new
pub async fn test_resources_polling_ingest_task_commits_new_data(mut client: KamuApiServerClient) {
    let temp_dir = tempfile::tempdir().unwrap();
    let data_path = temp_dir.path().join("data.csv");
    write(&data_path, "city,population\nA,1000\nB,2000\n").unwrap();
    let snapshot = city_population_root_snapshot(
        "city-population",
        &format!(r#"{{ kind: FilesGlob, path: "{}" }}"#, data_path.display()),
    );

    client.auth().login_as_kamu().await;
    let CreateDatasetResponse {
        dataset_id,
        dataset_alias,
    } = client
        .dataset()
        .create_dataset(&snapshot.escape_default().to_string())
        .await;
    let old_head = client.odf_transfer().head(&dataset_alias).await;

    let ctx = ResourceCtx::login_as_admin(&client).await;
    ctx.apply_polling_ingest("first", "city-population").await;
    let outcome = ctx.wait_full_outcome("first").await;

    assert_eq!(outcome["kind"], "Success", "{outcome:#}");
    let new_head = client.odf_transfer().head(&dataset_alias).await;
    let result = &outcome["result"];
    assert_eq!(result["kind"], "PollingIngestResult", "{outcome:#}");
    assert_eq!(result["oldBlockHash"], old_head.to_string(), "{outcome:#}");
    assert_eq!(result["newBlockHash"], new_head.to_string(), "{outcome:#}");
    assert_eq!(result["numRecords"], 2, "{outcome:#}");
    assert_eq!(result["hasMore"], false, "{outcome:#}");

    let data = client.dataset().tail_data(&dataset_id).await;
    assert_eq!(data.lines().skip(1).count(), 2, "{data}");

    ctx.apply_polling_ingest("second", "city-population").await;
    assert_eq!(ctx.wait_outcome("second").await, "NoOp");
    assert_eq!(client.odf_transfer().head(&dataset_alias).await, new_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An administrator compacts a root dataset, which keeps its records, and then
/// resets it to metadata, which drops them. Each task tells how it changed the
/// chain, and the next one of its kind finds nothing to do
pub async fn test_resources_compaction_tasks_rewrite_the_chain(mut client: KamuApiServerClient) {
    client.auth().login_as_kamu().await;
    let CreateDatasetResponse {
        dataset_id,
        dataset_alias,
    } = client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    client
        .dataset()
        .ingest_data(
            &dataset_alias,
            RequestBody::NdJson(DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2.into()),
        )
        .await;
    let ctx = ResourceCtx::login_as_admin(&client).await;
    let records = client.dataset().tail_data(&dataset_id).await;
    assert_eq!(records.lines().skip(1).count(), 4, "{records}");

    let old_head = client.odf_transfer().head(&dataset_alias).await;
    ctx.apply_compaction("compact", "player-scores").await;
    let compacted = ctx.wait_full_outcome("compact").await;
    let compacted_head = client.odf_transfer().head(&dataset_alias).await;
    assert_eq!(
        compacted,
        json!({
            "kind": "Success",
            "result": {
                "kind": "CompactionResult",
                "oldBlockHash": old_head,
                "newBlockHash": compacted_head,
                "oldNumBlocks": 6,
                "newNumBlocks": 5,
            },
        })
    );
    assert_eq!(client.dataset().tail_data(&dataset_id).await, records);

    ctx.apply_compaction("compact-again", "player-scores").await;
    assert_eq!(ctx.wait_outcome("compact-again").await, "NoOp");

    ctx.apply_reset_to_metadata("reset", "player-scores").await;
    let reset = ctx.wait_full_outcome("reset").await;
    let reset_head = client.odf_transfer().head(&dataset_alias).await;
    assert_eq!(
        reset,
        json!({
            "kind": "Success",
            "result": {
                "kind": "ResetToMetadataResult",
                "oldBlockHash": compacted_head,
                "newBlockHash": reset_head,
                "oldNumBlocks": 5,
                "newNumBlocks": 4,
            },
        })
    );
    assert_eq!(client.dataset().tail_data(&dataset_id).await, "");

    ctx.apply_reset_to_metadata("reset-again", "player-scores")
        .await;
    assert_eq!(ctx.wait_outcome("reset-again").await, "NoOp");
    assert_eq!(client.odf_transfer().head(&dataset_alias).await, reset_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A reset undoes a compaction, whose old blocks are still stored
pub async fn test_resources_reset_tasks_move_the_head(mut client: KamuApiServerClient) {
    client.auth().login_as_kamu().await;
    let CreateDatasetResponse {
        dataset_id,
        dataset_alias,
    } = client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    client
        .dataset()
        .ingest_data(
            &dataset_alias,
            RequestBody::NdJson(DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2.into()),
        )
        .await;
    let ctx = ResourceCtx::login_as_admin(&client).await;
    let records = client.dataset().tail_data(&dataset_id).await;
    let old_head = client.odf_transfer().head(&dataset_alias).await;
    ctx.apply_compaction("compact", "player-scores").await;
    assert_eq!(ctx.wait_outcome("compact").await, "Success");
    let compacted_head = client.odf_transfer().head(&dataset_alias).await;

    ctx.apply_reset(
        "undo",
        "player-scores",
        Some(&old_head),
        Some(&compacted_head),
    )
    .await;
    assert_eq!(
        ctx.wait_full_outcome("undo").await,
        json!({
            "kind": "Success",
            "result": {
                "kind": "ResetResult",
                "oldBlockHash": compacted_head,
                "newBlockHash": old_head,
            },
        })
    );
    assert_eq!(client.odf_transfer().head(&dataset_alias).await, old_head);
    assert_eq!(client.dataset().tail_data(&dataset_id).await, records);

    ctx.apply_reset("undo-again", "player-scores", Some(&old_head), None)
        .await;
    assert_eq!(ctx.wait_outcome("undo-again").await, "NoOp");

    ctx.apply_reset("stale", "player-scores", None, Some(&compacted_head))
        .await;
    let stale = ctx.wait_full_outcome("stale").await;
    assert_eq!(stale["recoverable"], false, "{stale:#}");
    assert_eq!(
        stale["error"],
        json!({
            "kind": "HeadMoved",
            "expectedHead": compacted_head,
            "actualHead": old_head,
        })
    );

    let unknown_head = odf::Multihash::from_digest_sha3_256(b"unknown");
    ctx.apply_reset("unknown", "player-scores", Some(&unknown_head), None)
        .await;
    let unknown = ctx.wait_full_outcome("unknown").await;
    assert_eq!(unknown["recoverable"], false, "{unknown:#}");
    assert_eq!(
        unknown["error"],
        json!({"kind": "ResetHeadNotFound", "newBlockHash": unknown_head})
    );
    assert_eq!(client.odf_transfer().head(&dataset_alias).await, old_head);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A derivative is verified by replaying its transform with the real engine. A
/// root whose data file was lost fails, and the task names the block
pub async fn test_resources_verify_tasks_check_the_data(mut client: KamuApiServerClient) {
    client.auth().login_as_kamu().await;
    let root = client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let derivative = client.dataset().create_leaderboard().await;
    let ctx = ResourceCtx::login_as_admin(&client).await;
    ctx.apply_transform("transform", "leaderboard").await;
    assert_eq!(ctx.wait_outcome("transform").await, "Success");

    ctx.apply_verify("replay", "leaderboard", true).await;
    assert_eq!(
        ctx.wait_full_outcome("replay").await,
        json!({
            "kind": "Success",
            "result": {
                "kind": "VerifyResult",
                "verifiedHead": client.odf_transfer().head(&derivative.dataset_alias).await,
                "replayedTransform": true,
            },
        })
    );

    let data_dir = client
        .get_workspace_path()
        .join(".kamu/datasets")
        .join(root.dataset_id.as_multibase().to_stack_string())
        .join("data");
    for file in read_dir(data_dir).unwrap() {
        remove_file(file.unwrap().path()).unwrap();
    }

    ctx.apply_verify("integrity", "player-scores", false).await;
    let failed = ctx.wait_full_outcome("integrity").await;
    assert_eq!(failed["recoverable"], false, "{failed:#}");
    assert_eq!(
        failed["error"],
        json!({
            "kind": "VerificationFailed",
            "problem": "DataDoesNotMatchMetadata",
            "blockHash": client.odf_transfer().head(&root.dataset_alias).await,
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
