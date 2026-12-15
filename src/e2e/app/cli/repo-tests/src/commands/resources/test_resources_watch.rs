// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_cli_puppet::{KamuCliPuppet, RunningCommand};
use pretty_assertions::assert_eq;

use crate::resources::ResourceCtx;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The changes are made by other processes, each in transactions of its own
pub async fn test_resources_watch_in_local_workspace(kamu: KamuCliPuppet) {
    let ctx = ResourceCtx::Local(kamu);
    ctx.apply_variable_set("other", "v1").await;

    let mut list = ctx
        .kamu()
        .spawn(["list", "vs", "--watch", "-o", "csv", "-w"]);
    let header = list.next_line().await.unwrap();
    assert!(
        header.starts_with("Name,ID,Phase,Updated,Generation,"),
        "{header}"
    );
    assert_eq!(next_change(&mut list).await, ["other", "Ready", "1"]);

    ctx.apply_variable_set("watched", "v1").await;
    assert_eq!(
        last_change(&mut list, "Ready").await,
        ["watched", "Ready", "1"]
    );

    let mut get = ctx.kamu().spawn(["get", "vs/watched", "--watch"]);
    let mut output = get.next_line().await.unwrap();

    ctx.apply_variable_set("watched", "v2").await;
    assert_eq!(
        last_change(&mut list, "Ready").await,
        ["watched", "Ready", "2"]
    );

    ctx.assert_deleted(
        ["delete", "vs/watched", "--force"],
        &["VariableSet/watched"],
    )
    .await;
    assert_eq!(
        last_change(&mut list, "Deleted").await,
        ["watched", "Deleted", "2"]
    );

    while let Some(line) = get.next_line().await {
        output.push('\n');
        output.push_str(&line);
    }
    let documents = output
        .split("\n---\n")
        .map(|document| serde_yaml::from_str::<serde_yaml::Value>(document).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(documents[0]["headers"]["generation"], 1, "{output}");
    let last = documents.last().unwrap();
    assert_eq!(last["headers"]["generation"], 2, "{output}");
    assert_eq!(last["status"]["phase"], "Deleted", "{output}");
    assert!(get.wait().await.success());

    for (args, error) in [
        (
            vec!["list", "vs", "--watch", "-o", "json"],
            "Output format `json` cannot be used with --watch",
        ),
        (
            vec!["list", "datasets", "--watch"],
            "--watch is supported only when listing resources",
        ),
        (
            vec!["get", "vs/other", "--watch", "-o", "name"],
            "`--watch` cannot be used with `-o name`",
        ),
        (
            vec!["get", "vs/other", "--watch", "--revealed"],
            "cannot be used with",
        ),
        (vec!["get", "vs/missing", "--watch"], "was not found"),
    ] {
        ctx.assert_failure(args, Some(&[error])).await;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Name, phase and generation of the next row
async fn next_change(list: &mut RunningCommand) -> [String; 3] {
    let line = list.next_line().await.expect("the watch has ended");
    let cells = line
        .split(',')
        .map(|cell| cell.trim_matches('"').to_owned())
        .collect::<Vec<_>>();
    [cells[0].clone(), cells[2].clone(), cells[4].clone()]
}

/// A reading may or may not catch the phases in between
async fn last_change(list: &mut RunningCommand, phase: &str) -> [String; 3] {
    loop {
        let change = next_change(list).await;
        if change[1] == phase {
            return change;
        }
    }
}
