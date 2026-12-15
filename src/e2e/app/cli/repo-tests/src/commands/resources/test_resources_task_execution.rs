// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use kamu_cli_e2e_common::{KamuApiServerClient, KamuApiServerClientExt};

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
    let token = client.auth().login_with_password("kamu", "kamu.dev").await;
    let ctx = ResourceCtx::remote_from_server_with_token(
        &client,
        ResourceCtx::DEFAULT_REMOTE_CONTEXT,
        &token,
    )
    .await;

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
