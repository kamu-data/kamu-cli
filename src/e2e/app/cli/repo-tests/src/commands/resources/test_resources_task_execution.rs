// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use kamu_cli_e2e_common::KamuApiServerClient;

use crate::resources::{ResourceCtx, WatchReader};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The first probe holds the key of the other two until it is cancelled while
/// running; the second is cancelled in the queue behind it, and the third runs
/// once the key is free
pub async fn test_resources_task_runs_on_api_server(client: KamuApiServerClient) {
    // Only an administrator creates tasks
    let ctx = ResourceCtx::login_as_admin(&client).await;

    ctx.apply_probe("running", "24h").await;
    ctx.apply_probe("queued", "0s").await;
    ctx.apply_probe("last", "0s").await;

    for name in ["queued", "running"] {
        ctx.stdout(["--yes", "delete", "tasks", name]).await;
        assert_eq!(ctx.wait_outcome(name).await, "Cancelled", "{name}");
    }
    assert_eq!(ctx.wait_outcome("last").await, "Success");
}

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

    let mut last = first;
    while let Some(line) = get.next_line().await {
        last = serde_json::from_str(&line).unwrap();
    }
    assert_eq!(last["status"]["phase"], "Deleted", "{last:#}");
    assert!(get.wait().await.success());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
