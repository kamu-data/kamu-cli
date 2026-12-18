// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::{Duration, Instant};

use super::ResourceCtx;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Tasks, which only an administrator creates
impl ResourceCtx {
    pub const TASK_SCHEMA: &'static str = "https://opendatafabric.org/schemas/tasks/v1alpha1/Task";
    pub const PROBE_KIND: &'static str = "https://kamu.dev/schemas/tasks/v1alpha1/Probe";
    const TASK_OUTCOME_CONDITION: &'static str =
        "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskOutcome";

    pub fn compaction_manifest(dataset: &str) -> String {
        indoc::formatdoc!(
            r#"
            $schema: {task_schema}
            headers: {{}}
            spec:
              kind: Compaction
              target: Dataset:{dataset}
            "#,
            task_schema = Self::TASK_SCHEMA,
        )
    }

    pub async fn apply_compaction(&self, dataset: &str) {
        let manifest = Self::compaction_manifest(dataset);
        self.assert_success_with_stdin(["apply", "--stdin"], &manifest, None)
            .await;
    }

    pub async fn apply_transform(&self, name: &str, dataset: &str) {
        let manifest = indoc::formatdoc!(
            r#"
            $schema: {task_schema}
            headers:
              name: {name}
            spec:
              kind: Transform
              target: Dataset:{dataset}
            "#,
            task_schema = Self::TASK_SCHEMA,
        );
        self.assert_success_with_stdin(["apply", "--stdin"], &manifest, None)
            .await;
    }

    pub async fn apply_probe(&self, name: &str, duration: &str) {
        self.apply_probe_with_key(name, duration, "e2e").await;
    }

    /// Tasks with one concurrency key run one at a time, whatever their kinds
    pub async fn apply_probe_with_key(&self, name: &str, duration: &str, concurrency_key: &str) {
        let manifest = indoc::formatdoc!(
            r#"
            $schema: {task_schema}
            headers:
              name: {name}
            spec:
              kind: {probe_kind}
              duration: {duration}
              concurrencyKey: {concurrency_key}
            "#,
            task_schema = Self::TASK_SCHEMA,
            probe_kind = Self::PROBE_KIND,
        );
        self.assert_success_with_stdin(["apply", "--stdin"], &manifest, None)
            .await;
    }

    /// The row in `kamu list tasks` of the first task found running
    pub async fn wait_any_running(&self) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let rows = self.list_json(&["tasks"]).await;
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

    /// The kind of the task's outcome, once its deletion completed
    pub async fn wait_outcome(&self, name: &str) -> String {
        self.wait_full_outcome(name).await["kind"]
            .as_str()
            .unwrap()
            .to_string()
    }

    /// The task's outcome with its result or error, once its deletion completed
    pub async fn wait_full_outcome(&self, name: &str) -> serde_json::Value {
        let args = ["tasks", name, "--include-deleted"];
        self.wait_until_phase(&args, "Deleted").await;

        let view = self
            .get_one(["get"].into_iter().chain(args))
            .await
            .into_json();
        view["status"]["conditions"][Self::TASK_OUTCOME_CONDITION].clone()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
