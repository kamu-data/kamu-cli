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

use super::ResourceCtx;
use crate::utils::generate_password;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Tasks, which only an administrator creates
impl ResourceCtx {
    pub const TASK_SCHEMA: &'static str = "https://opendatafabric.org/schemas/tasks/v1alpha1/Task";
    pub const PROBE_KIND: &'static str = "https://kamu.dev/schemas/tasks/v1alpha1/Probe";
    const TASK_OUTCOME_CONDITION: &'static str =
        "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskOutcome";

    /// [`Self::remote_from_server`] with the rights of a predefined account
    pub async fn login(client: &KamuApiServerClient, account_name: &str) -> Self {
        Self::login_with_password(client, account_name, &generate_password(&account_name)).await
    }

    /// [`Self::remote_from_server`] with the rights of the default account
    pub async fn login_as_admin(client: &KamuApiServerClient) -> Self {
        Self::login_with_password(client, "kamu", "kamu.dev").await
    }

    async fn login_with_password(
        client: &KamuApiServerClient,
        account_name: &str,
        password: &str,
    ) -> Self {
        let mut client = client.clone();
        let token = client
            .auth()
            .login_with_password(account_name, password)
            .await;
        Self::remote_from_server_with_token(&client, Self::DEFAULT_REMOTE_CONTEXT, &token).await
    }

    pub async fn add_root_dataset(&self, dataset: &str) {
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
        self.assert_success_with_stdin(["add", "--stdin"], &snapshot, None)
            .await;
    }

    pub async fn apply_compaction(&self, dataset: &str) {
        let manifest = indoc::formatdoc!(
            r#"
            $schema: {task_schema}
            headers: {{}}
            spec:
              kind: Compaction
              target: Dataset:{dataset}
            "#,
            task_schema = Self::TASK_SCHEMA,
        );
        self.assert_success_with_stdin(["apply", "--stdin"], &manifest, None)
            .await;
    }

    pub async fn apply_probe(&self, name: &str, duration: &str) {
        let manifest = indoc::formatdoc!(
            r#"
            $schema: {task_schema}
            headers:
              name: {name}
            spec:
              kind: {probe_kind}
              duration: {duration}
              concurrencyKey: e2e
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
        let args = ["tasks", name, "--include-deleted"];
        self.wait_until_phase(&args, "Deleted").await;

        let view = self
            .get_one(["get"].into_iter().chain(args))
            .await
            .into_json();
        view["status"]["conditions"][Self::TASK_OUTCOME_CONDITION]["kind"]
            .as_str()
            .unwrap()
            .to_string()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
