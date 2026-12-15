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

    let mut list = CsvWatch::start(&ctx).await;
    assert_eq!(list.next_change().await, ["other", "Ready", "1"]);

    ctx.apply_variable_set("watched", "v1").await;
    assert_eq!(
        list.next_change_to("Ready").await,
        ["watched", "Ready", "1"]
    );

    let get = YamlWatch::start(&ctx, "vs/watched").await;

    ctx.apply_variable_set("watched", "v2").await;
    assert_eq!(
        list.next_change_to("Ready").await,
        ["watched", "Ready", "2"]
    );

    ctx.assert_deleted(
        ["delete", "vs/watched", "--force"],
        &["VariableSet/watched"],
    )
    .await;
    assert_eq!(
        list.next_change_to("Deleted").await,
        ["watched", "Deleted", "2"]
    );

    let documents = get.finish().await;
    assert_eq!(documents[0]["headers"]["generation"], 1, "{documents:#?}");
    let last = documents.last().unwrap();
    assert_eq!(last["headers"]["generation"], 2, "{documents:#?}");
    assert_eq!(last["status"]["phase"], "Deleted", "{documents:#?}");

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

/// Reads the rows of a watched listing of variable sets, printed as CSV
struct CsvWatch {
    command: RunningCommand,
}

impl CsvWatch {
    async fn start(ctx: &ResourceCtx) -> Self {
        let mut command = ctx
            .kamu()
            .spawn(["list", "vs", "--watch", "-o", "csv", "-w"]);
        let header = command.next_line().await.unwrap();
        assert!(
            header.starts_with("Name,ID,Phase,Updated,Generation,"),
            "{header}"
        );
        Self { command }
    }

    /// Name, phase and generation of the next row
    async fn next_change(&mut self) -> [String; 3] {
        let line = self.command.next_line().await.expect("the watch has ended");
        let cells = line
            .split(',')
            .map(|cell| cell.trim_matches('"').to_owned())
            .collect::<Vec<_>>();
        [cells[0].clone(), cells[2].clone(), cells[4].clone()]
    }

    /// The next change to `phase`. A reading may or may not catch the phases in
    /// between
    async fn next_change_to(&mut self, phase: &str) -> [String; 3] {
        loop {
            let change = self.next_change().await;
            if change[1] == phase {
                return change;
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reads the YAML documents a watch of one resource prints
struct YamlWatch {
    command: RunningCommand,
    first_line: String,
}

impl YamlWatch {
    /// Returns once the first document is being printed, so later changes are
    /// changes to the watch
    async fn start(ctx: &ResourceCtx, selector: &str) -> Self {
        let mut command = ctx.kamu().spawn(["get", selector, "--watch"]);
        let first_line = command.next_line().await.unwrap();
        Self {
            command,
            first_line,
        }
    }

    /// Every document, once the watch has ended
    async fn finish(self) -> Vec<serde_yaml::Value> {
        let mut lines = vec![self.first_line];
        lines.extend(self.command.finish().await);
        lines
            .join("\n")
            .split("\n---\n")
            .map(|document| serde_yaml::from_str(document).unwrap())
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
