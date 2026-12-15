// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use std::time::{Duration, Instant};

use kamu_cli_e2e_common::{KamuApiServerClient, KamuApiServerClientExt};
use kamu_cli_puppet::RunningCommand;

use crate::resources::ResourceCtx;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const TASK_SCHEMA: &str = "https://opendatafabric.org/schemas/tasks/v1alpha1/Task";
const TASK_OUTCOME_CONDITION: &str =
    "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskOutcome";
const PROBE_KIND: &str = "https://kamu.dev/schemas/tasks/v1alpha1/Probe";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The first probe holds the key of the other two until it is cancelled while
/// running; the second is cancelled in the queue behind it, and the third runs
/// once the key is free
pub async fn test_resources_task_runs_on_api_server(mut client: KamuApiServerClient) {
    // Only an administrator creates tasks
    let ctx = login_as_admin(&mut client).await;

    apply_probe(&ctx, "running", "24h").await;
    apply_probe(&ctx, "queued", "0s").await;
    apply_probe(&ctx, "last", "0s").await;

    for name in ["queued", "running"] {
        ctx.stdout(["--yes", "delete", "tasks", name]).await;
        assert_eq!(wait_outcome(&ctx, name).await, "Cancelled", "{name}");
    }
    assert_eq!(wait_outcome(&ctx, "last").await, "Success");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Two tasks from one manifest without a name, followed and cancelled with the
/// generic resource commands
pub async fn test_resources_task_followed_through_cli(mut client: KamuApiServerClient) {
    let ctx = login_as_admin(&mut client).await;
    let manifest = indoc::formatdoc!(
        r#"
        $schema: {TASK_SCHEMA}
        headers: {{}}
        spec:
          kind: {PROBE_KIND}
          duration: 24h
        "#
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
    let row = wait_any_running(&ctx).await;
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
        $schema: {TASK_SCHEMA}
        headers:
          name: {running}
        spec:
          kind: {PROBE_KIND}
          duration: 1h
        "#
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
        assert_eq!(wait_outcome(&ctx, name).await, "Cancelled", "{name}");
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
pub async fn test_resources_task_watched_on_api_server(mut client: KamuApiServerClient) {
    let ctx = login_as_admin(&mut client).await;
    apply_probe(&ctx, "long", "24h").await;
    wait_any_running(&ctx).await;

    let mut list = ctx.kamu().spawn(["list", "tasks", "--watch"]);
    wait_row(&mut list, |row| row["Name"] == "long").await;

    let mut get = ctx
        .kamu()
        .spawn(["get", "tasks/long", "--watch", "-o", "json"]);
    let first = next_row(&mut get).await;
    assert_eq!(first["status"]["phase"], "Ready", "{first:#}");

    // Waits for the key of the first one, then ends at once
    apply_probe(&ctx, "short", "0s").await;
    let row = wait_row(&mut list, |row| row["Name"] == "short").await;
    assert_eq!(row["Status"], "Queued", "{row:#}");
    ctx.stdout(["--yes", "delete", "tasks/long"]).await;

    let is_finished = |name: &'static str| {
        move |row: &serde_json::Value| row["Name"] == name && row["Status"] == "Finished"
    };
    let row = wait_row(&mut list, is_finished("long")).await;
    assert_eq!(row["Outcome"], "Cancelled", "{row:#}");
    let row = wait_row(&mut list, is_finished("short")).await;
    assert_eq!(row["Outcome"], "Success", "{row:#}");

    let mut last = first;
    while let Some(line) = get.next_line().await {
        last = serde_json::from_str(&line).unwrap();
    }
    assert_eq!(last["status"]["phase"], "Deleted", "{last:#}");
    assert!(get.wait().await.success());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn next_row(command: &mut RunningCommand) -> serde_json::Value {
    let line = command.next_line().await.expect("the command has ended");
    serde_json::from_str(&line).unwrap()
}

/// Skips rows until the expected one
async fn wait_row(
    command: &mut RunningCommand,
    is_expected: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    loop {
        let row = next_row(command).await;
        if is_expected(&row) {
            return row;
        }
    }
}

async fn login_as_admin(client: &mut KamuApiServerClient) -> ResourceCtx {
    let token = client.auth().login_with_password("kamu", "kamu.dev").await;
    ResourceCtx::remote_from_server_with_token(client, ResourceCtx::DEFAULT_REMOTE_CONTEXT, &token)
        .await
}

/// The row in `kamu list tasks` of the first task found running
async fn wait_any_running(ctx: &ResourceCtx) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        let rows = ctx.list_json(&["tasks"]).await;
        if let Some(row) = rows
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["Status"] == "Running")
        {
            return row.clone();
        }
        assert!(Instant::now() < deadline, "no task is running: {rows:#}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn apply_probe(ctx: &ResourceCtx, name: &str, duration: &str) {
    let manifest = indoc::formatdoc!(
        r#"
        $schema: {TASK_SCHEMA}
        headers:
          name: {name}
        spec:
          kind: {PROBE_KIND}
          duration: {duration}
          concurrencyKey: e2e
        "#
    );
    ctx.assert_success_with_stdin(["apply", "--stdin"], &manifest, None)
        .await;
}

/// The kind of the task's outcome, once its deletion completed
async fn wait_outcome(ctx: &ResourceCtx, name: &str) -> String {
    let args = ["tasks", name, "--include-deleted"];
    ctx.wait_until_phase(&args, "Deleted").await;

    let view = ctx
        .get_one(["get"].into_iter().chain(args))
        .await
        .into_json();
    view["status"]["conditions"][TASK_OUTCOME_CONDITION]["kind"]
        .as_str()
        .unwrap()
        .to_string()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
