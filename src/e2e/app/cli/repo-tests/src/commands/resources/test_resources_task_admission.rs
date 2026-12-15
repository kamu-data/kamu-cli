// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_cli_e2e_common::DATASET_ROOT_PLAYER_SCORES_SNAPSHOT_STR;
use kamu_cli_puppet::KamuCliPuppet;
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::resources::ResourceCtx;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const TASK_SCHEMA: &str = "https://opendatafabric.org/schemas/tasks/v1alpha1/Task";
const TASK_OUTCOME_CONDITION: &str =
    "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskOutcome";
const UNSERVED_KIND: &str = "Compaction";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// No worker serves a kind yet, so an applied task is rejected: it finishes
/// with an unrecoverable `Failed` outcome and is deleted before `apply`
/// returns. Only administrators create tasks, which the server's e2e user is
/// not, so the scenario runs in a local workspace
pub async fn test_resources_task_of_an_unserved_kind_is_rejected(kamu: KamuCliPuppet) {
    kamu.execute_with_input(["add", "--stdin"], DATASET_ROOT_PLAYER_SCORES_SNAPSHOT_STR)
        .await
        .success();
    let ctx = ResourceCtx::Local(kamu);
    let manifest = indoc::formatdoc!(
        r#"
        $schema: {TASK_SCHEMA}
        headers: {{}}
        spec:
          kind: {UNSERVED_KIND}
          target: Dataset:player-scores
        "#
    );
    ctx.assert_success_with_stdin(["apply", "--stdin"], &manifest, None)
        .await;

    let names = ctx
        .list_names_and_phases(&["tasks", "--include-deleted"])
        .await;
    let [(name, phase)] = names.as_slice() else {
        panic!("expected one task, got {names:?}");
    };
    assert_eq!(phase, "Deleted");

    let view = ctx
        .stdout_yaml_as_json(["get", "tasks", name, "--include-deleted", "-o", "yaml"])
        .await;
    let outcome = &view["status"]["conditions"][TASK_OUTCOME_CONDITION];
    assert_eq!(outcome["kind"], json!("Failed"), "{view:#}");
    assert_eq!(outcome["recoverable"], json!(false), "{view:#}");
    assert_eq!(
        outcome["error"],
        json!({"kind": "UnsupportedTaskKind", "taskKind": UNSERVED_KIND}),
        "{view:#}"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
