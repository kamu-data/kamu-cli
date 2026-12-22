// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Write;
use std::time::{Duration, Instant};

use kamu_cli_e2e_common::KamuApiServerClient;

use super::ResourceCtx;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Tasks, which administrators create, and those who maintain their target
impl ResourceCtx {
    pub const TASK_SCHEMA: &'static str = "https://opendatafabric.org/schemas/tasks/v1alpha1/Task";
    pub const PROBE_KIND: &'static str = "https://kamu.dev/schemas/tasks/v1alpha1/Probe";
    const POLLING_INGEST_KIND: &'static str =
        "https://kamu.dev/schemas/tasks/v1alpha1/PollingIngest";
    const RESET_TO_METADATA_KIND: &'static str =
        "https://kamu.dev/schemas/tasks/v1alpha1/ResetToMetadata";
    /// The kind of a sync task, and the field of its remote endpoint
    const SYNC_FROM: (&'static str, &'static str) = ("SyncFrom", "source");
    const SYNC_TO: (&'static str, &'static str) = ("SyncTo", "destination");
    const TASK_OUTCOME_CONDITION: &'static str =
        "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskOutcome";

    /// A kind that no worker serves: its task is rejected right after it is applied
    pub fn garbage_collection_manifest(dataset: &str) -> String {
        Self::task_manifest(
            None,
            &format!("kind: GarbageCollection\ntarget: Dataset:{dataset}\n"),
        )
    }

    pub async fn apply_garbage_collection(&self, dataset: &str) {
        self.apply_manifest(&Self::garbage_collection_manifest(dataset))
            .await;
    }

    pub async fn apply_transform(&self, name: &str, dataset: &str) {
        self.apply_dataset_task(name, "Transform", dataset).await;
    }

    pub async fn apply_polling_ingest(&self, name: &str, dataset: &str) {
        self.apply_dataset_task(name, Self::POLLING_INGEST_KIND, dataset)
            .await;
    }

    pub async fn apply_compaction(&self, name: &str, dataset: &str) {
        self.apply_dataset_task(name, "Compaction", dataset).await;
    }

    pub async fn apply_reset_to_metadata(&self, name: &str, dataset: &str) {
        self.apply_dataset_task(name, Self::RESET_TO_METADATA_KIND, dataset)
            .await;
    }

    /// Without `new_head`, to the `Seed`
    pub async fn apply_reset(
        &self,
        name: &str,
        dataset: &str,
        new_head: Option<&odf::Multihash>,
        old_head: Option<&odf::Multihash>,
    ) {
        let heads = [("newBlockHash", new_head), ("oldBlockHash", old_head)];
        let heads: Vec<_> = heads
            .into_iter()
            .filter_map(|(field, head)| Some((field, head?.to_string())))
            .collect();
        self.apply_dataset_task_with(name, "Reset", dataset, &heads)
            .await;
    }

    pub async fn apply_verify(&self, name: &str, dataset: &str, replay_transform: bool) {
        let fields = [("replayTransform", replay_transform.to_string())];
        self.apply_dataset_task_with(name, "Verify", dataset, &fields)
            .await;
    }

    async fn apply_dataset_task(&self, name: &str, kind: &str, dataset: &str) {
        self.apply_dataset_task_with(name, kind, dataset, &[]).await;
    }

    /// `fields` are those of the spec besides its kind and target
    async fn apply_dataset_task_with(
        &self,
        name: &str,
        kind: &str,
        dataset: &str,
        fields: &[(&str, String)],
    ) {
        let mut spec = format!("kind: {kind}\ntarget: Dataset:{dataset}\n");
        for (field, value) in fields {
            writeln!(spec, "{field}: {value}").unwrap();
        }
        self.apply_manifest(&Self::task_manifest(Some(name), &spec))
            .await;
    }

    /// A pull from `url`, with the bearer token at `API_TOKEN` of the secret set
    /// `secret_set`, if any
    pub async fn apply_sync_from(
        &self,
        name: &str,
        dataset: &str,
        url: &str,
        secret_set: Option<&str>,
    ) {
        self.apply_manifest(&Self::sync_manifest(
            name,
            Self::SYNC_FROM,
            dataset,
            url,
            secret_set,
        ))
        .await;
    }

    /// A push to `url`, as [`Self::apply_sync_from`]
    pub async fn apply_sync_to(
        &self,
        name: &str,
        dataset: &str,
        url: &str,
        secret_set: Option<&str>,
    ) {
        self.apply_manifest(&Self::sync_manifest(
            name,
            Self::SYNC_TO,
            dataset,
            url,
            secret_set,
        ))
        .await;
    }

    /// A push to `url` without credentials, which apply refuses with `error`
    pub async fn assert_sync_to_refused(&self, dataset: &str, url: &str, error: &str) {
        let manifest = Self::sync_manifest("refused", Self::SYNC_TO, dataset, url, None);
        self.assert_failure_with_stdin(["apply", "--stdin"], &manifest, Some(&[error]))
            .await;
    }

    fn sync_manifest(
        name: &str,
        (kind, endpoint_field): (&str, &str),
        dataset: &str,
        url: &str,
        secret_set: Option<&str>,
    ) -> String {
        let mut spec = indoc::formatdoc!(
            r#"
            kind: {kind}
            target: Dataset:{dataset}
            {endpoint_field}:
              url: {url}
            "#
        );
        if let Some(secret_set) = secret_set {
            writeln!(
                spec,
                "  auth: {{ kind: Bearer, token: {{ type: SecretSet, name: {secret_set}, path: \
                 API_TOKEN }} }}"
            )
            .unwrap();
        }
        Self::task_manifest(Some(name), &spec)
    }

    pub async fn apply_probe(&self, name: &str, duration: &str) {
        self.apply_probe_with_key(name, duration, "e2e").await;
    }

    /// Tasks with one concurrency key run one at a time, whatever their kinds
    pub async fn apply_probe_with_key(&self, name: &str, duration: &str, concurrency_key: &str) {
        let spec = indoc::formatdoc!(
            r#"
            kind: {probe_kind}
            duration: {duration}
            concurrencyKey: {concurrency_key}
            "#,
            probe_kind = Self::PROBE_KIND,
        );
        self.apply_manifest(&Self::task_manifest(Some(name), &spec))
            .await;
    }

    /// A `Task` manifest, named unless `name` is `None`, whose spec is the
    /// given YAML mapping
    fn task_manifest(name: Option<&str>, spec: &str) -> String {
        let headers = match name {
            Some(name) => format!("\n  name: {name}"),
            None => " {}".to_string(),
        };
        let mut manifest = format!(
            "$schema: {task_schema}\nheaders:{headers}\nspec:\n",
            task_schema = Self::TASK_SCHEMA,
        );
        for line in spec.lines() {
            manifest.push_str("  ");
            manifest.push_str(line);
            manifest.push('\n');
        }
        manifest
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

    /// As [`Self::assert_dataset_tasks`], listed by an administrator
    pub async fn assert_admin_sees_dataset_tasks(
        client: &KamuApiServerClient,
        dataset: &str,
        kind: &str,
        outcomes: &[&str],
    ) {
        Self::login_as_admin(client)
            .await
            .assert_dataset_tasks(dataset, kind, outcomes)
            .await;
    }

    /// As [`Self::assert_dataset_tasks_of_kinds`], listed by an administrator
    pub async fn assert_admin_sees_dataset_tasks_of_kinds(
        client: &KamuApiServerClient,
        dataset: &str,
        tasks: &[(&str, &str)],
    ) {
        Self::login_as_admin(client)
            .await
            .assert_dataset_tasks_of_kinds(dataset, tasks)
            .await;
    }

    /// Every task of the dataset is of `kind`, and they ended with `outcomes`, in
    /// any order
    pub async fn assert_dataset_tasks(&self, dataset: &str, kind: &str, outcomes: &[&str]) {
        let expected: Vec<_> = outcomes.iter().map(|outcome| (kind, *outcome)).collect();
        self.assert_dataset_tasks_of_kinds(dataset, &expected).await;
    }

    /// The tasks of the dataset are of these kinds and ended with these outcomes,
    /// in any order
    pub async fn assert_dataset_tasks_of_kinds(&self, dataset: &str, tasks: &[(&str, &str)]) {
        let listing = self
            .list_json(&["tasks", "--target", dataset, "--include-deleted"])
            .await;
        let mut found: Vec<_> = listing
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["Kind"].as_str().unwrap_or_default(),
                    row["Outcome"].as_str().unwrap_or_default(),
                )
            })
            .collect();
        found.sort_unstable();
        let mut expected = tasks.to_vec();
        expected.sort_unstable();
        pretty_assertions::assert_eq!(found, expected, "{listing:#}");
    }

    /// The name of a task of the dataset that ended as failed, deleted ones
    /// included; panics if there is none
    pub async fn name_of_failed_task_of(&self, dataset: &str) -> String {
        let listing = self
            .list_json(&["tasks", "--target", dataset, "--include-deleted"])
            .await;
        let failed = listing
            .as_array()
            .unwrap()
            .iter()
            .find(|task| task["Outcome"] == "Failed")
            .unwrap_or_else(|| panic!("No failed task of {dataset}: {listing:#}"));
        failed["Name"].as_str().unwrap().to_string()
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
