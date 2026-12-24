// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use kamu_cli_e2e_common::{AccessToken, KamuApiServerClient, KamuApiServerClientExt};
use kamu_cli_puppet::KamuCliPuppet;
use kamu_cli_puppet::extensions::KamuCliPuppetExt;

use super::{CliOutput, fixtures};
use crate::utils::generate_password;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Abstraction over *where* resource CLI commands run, so a single scenario
/// body can be exercised against both the implicit `local` context and a
/// `remote` context backed by a running API server.
///
/// The enum owns the workspace [`KamuCliPuppet`]. There are two ways to target
/// a remote context, and both are valid CLI usage:
///
/// 1. **Active-context switch** (this type's default): `context use <name>` is run once at
///    construction so plain commands target the remote. Used by the general lifecycle scenarios.
/// 2. **Per-command `--context <name>`**: every resource command (`apply`, `get`, `list`, `delete`,
///    `summary`, `context api-resources`) flattens `ResourceContextArgs` and accepts `--context`.
///    Append it explicitly via [`ResourceCtx::context_override_arg`]. The dedicated
///    context-override scenario focuses on this path.
///
/// The only command that does *not* accept `--context` is the bare `context`
/// switcher itself, so the flag must never be appended to it.
pub enum ResourceCtx {
    /// Commands run against the puppet's own workspace (implicit `local`
    /// context).
    Local(KamuCliPuppet),
    /// Commands run against a registered remote context that has been made the
    /// active context.
    Remote {
        kamu: KamuCliPuppet,
        context_name: String,
    },
}

impl ResourceCtx {
    /// Default remote context name used by [`ResourceCtx::remote_from_server`].
    pub const DEFAULT_REMOTE_CONTEXT: &'static str = "prod";

    /// Build a remote context from a running API server: obtain an e2e token,
    /// create a fresh multi-tenant CLI workspace, register the server as a
    /// named resource context (authenticating in the same command), and switch
    /// the active context to it.
    ///
    /// Mirrors the combined CLI↔server pattern in
    /// `crate::test_smart_transfer_protocol`.
    ///
    /// Note on server-side config: the local CLI workspace created here is
    /// deliberately *unconfigured*. When a command targets a remote context,
    /// the CLI is a thin client and the work (e.g. `SecretSet` encryption)
    /// happens on the API server. So any config the scenario needs in the
    /// remote case (such as the secrets encryption key) must be supplied to
    /// the *server* — which the `kamu_cli_resource_e2e_test!` macro does by
    /// passing the same `options` (incl. `with_kamu_config`) to the
    /// `run_api_server` harness.
    pub async fn remote_from_server(client: &mut KamuApiServerClient, context_name: &str) -> Self {
        let token = client.auth().login_as_e2e_user().await;
        Self::remote_from_server_with_token(client, context_name, &token).await
    }

    /// [`Self::remote_from_server`] with the rights of `token`, obtained from
    /// the server
    pub async fn remote_from_server_with_token(
        client: &KamuApiServerClient,
        context_name: &str,
        token: &AccessToken,
    ) -> Self {
        let server_url = client.get_base_url().clone();

        let kamu = KamuCliPuppet::new_workspace_tmp_multi_tenant().await;

        kamu.execute([
            "context",
            "add",
            context_name,
            "--url",
            server_url.as_str(),
            "--access-token",
            token.as_str(),
        ])
        .await
        .success();

        // Make the remote context active so plain commands target it.
        kamu.execute(["context", "use", context_name])
            .await
            .success();

        Self::Remote {
            kamu,
            context_name: context_name.to_string(),
        }
    }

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

    /// The underlying CLI puppet (e.g. for `--account` switching or workspace
    /// inspection).
    pub fn kamu(&self) -> &KamuCliPuppet {
        match self {
            Self::Local(kamu) | Self::Remote { kamu, .. } => kamu,
        }
    }

    /// Mutable access to the underlying CLI puppet for harness-level state
    /// changes such as switching the active account.
    pub fn kamu_mut(&mut self) -> &mut KamuCliPuppet {
        match self {
            Self::Local(kamu) | Self::Remote { kamu, .. } => kamu,
        }
    }

    /// Create an account in the current CLI workspace.
    pub async fn create_account(&self, account_name: &odf::AccountName) {
        self.kamu().create_account(account_name).await;
    }

    /// Switch the active account used by subsequent CLI invocations.
    pub fn set_account(&mut self, account_name: Option<odf::AccountName>) {
        self.kamu_mut().set_account(account_name);
    }

    /// The registered remote context name, if this is a remote context.
    pub fn context_name(&self) -> Option<&str> {
        match self {
            Self::Local(_) => None,
            Self::Remote { context_name, .. } => Some(context_name),
        }
    }

    /// `["--context", "<name>"]` for a remote context, empty for local.
    ///
    /// Append this to a resource command's args to exercise the per-command
    /// `--context` override path (mode 2). Never append it to the bare
    /// `context` switcher, which does not accept the flag.
    pub fn context_override_arg(&self) -> Vec<String> {
        match self.context_name() {
            Some(name) => vec!["--context".to_string(), name.to_string()],
            None => Vec::new(),
        }
    }

    /// Collect command arguments into an owned vector.
    ///
    /// No context flag is injected: the active context (set up at construction
    /// for the remote case) already determines the target. For per-invocation
    /// `--context` overriding, append [`ResourceCtx::context_override_arg`] in
    /// the scenario.
    pub fn args<I, S>(&self, args: I) -> Vec<String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        args.into_iter().map(Into::into).collect()
    }

    /// Collect command arguments and append `--context <context_name>`.
    ///
    /// This is for scenarios that intentionally exercise per-command context
    /// overrides, including commands targeting a remote context while the
    /// active context remains `local`.
    pub fn args_with_context<I, S>(&self, args: I, context_name: &str) -> Vec<String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut full = self.args(args);
        full.push("--context".to_string());
        full.push(context_name.to_string());
        full
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Thin command pass-throughs
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    /// Run a command (against the active context) and assert success.
    /// `expected` regex lines are matched against stderr (the CLI emits its
    /// human-readable status there; stdout carries data output).
    pub async fn assert_success<I, S>(&self, args: I, expected: Option<&[&str]>)
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        self.kamu()
            .assert_success_command_execution(full, None, expected.map(<[&str]>::to_vec))
            .await;
    }

    /// Run a command (against the active context) and assert failure.
    /// `expected` regex lines are matched against stderr.
    pub async fn assert_failure<I, S>(&self, args: I, expected: Option<&[&str]>)
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        self.kamu()
            .assert_failure_command_execution(full, None, expected.map(<[&str]>::to_vec))
            .await;
    }

    /// Lines `kamu delete` prints in this context when it deleted `deleted`,
    /// given as `Type/name`.
    fn delete_report(&self, deleted: &[&str]) -> Vec<String> {
        match self {
            Self::Local(_) => Self::local_delete_report(deleted),
            Self::Remote { .. } => Self::remote_delete_report(deleted),
        }
    }

    /// A local workspace reports the deletion once controllers have cleaned up.
    fn local_delete_report(deleted: &[&str]) -> Vec<String> {
        let count = deleted.len();
        Self::delete_report_lines(
            "Deleted",
            deleted,
            format!("Summary {count} item(s): {count} deleted, 0 ignored, 0 failed"),
        )
    }

    /// A server reports the deletion at the time of its response, before it
    /// processes the deletion's messages.
    fn remote_delete_report(deleted: &[&str]) -> Vec<String> {
        let count = deleted.len();
        Self::delete_report_lines(
            "Deleting",
            deleted,
            format!("Summary {count} item(s): 0 deleted, {count} deleting, 0 ignored, 0 failed"),
        )
    }

    fn delete_report_lines(label: &str, deleted: &[&str], summary: String) -> Vec<String> {
        deleted
            .iter()
            .map(|name| format!("{label}: {name}"))
            .chain([summary])
            .collect()
    }

    /// Run a `kamu delete` and assert it deleted exactly `deleted`, given as
    /// `Type/name`, reported in that order.
    pub async fn assert_deleted<I, S>(&self, args: I, deleted: &[&str])
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.assert_delete_report(self.args(args), self.delete_report(deleted))
            .await;
    }

    /// Run a `kamu delete` with `--context <context_name>`, naming a remote
    /// context, and assert it deleted exactly `deleted`, given as `Type/name`,
    /// reported in that order.
    pub async fn assert_deleted_in_context<I, S>(
        &self,
        args: I,
        context_name: &str,
        deleted: &[&str],
    ) where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.assert_delete_report(
            self.args_with_context(args, context_name),
            Self::remote_delete_report(deleted),
        )
        .await;
    }

    /// Run a `kamu delete` and assert it deleted exactly `deleted`, given as
    /// `Type/name`, reported in any order.
    pub async fn assert_deleted_in_any_order<I, S>(&self, args: I, deleted: &[&str])
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        let command_name = full.join(" ");
        let output = self.stderr(full).await;
        let report = self.delete_report(deleted);
        CliOutput::assert_contains_all(
            &output,
            &report.iter().map(String::as_str).collect::<Vec<_>>(),
            &command_name,
        );
    }

    async fn assert_delete_report(&self, args: Vec<String>, report: Vec<String>) {
        let expected = report
            .iter()
            .map(|line| regex::escape(line))
            .collect::<Vec<_>>();
        self.assert_success(
            args,
            Some(&expected.iter().map(String::as_str).collect::<Vec<_>>()),
        )
        .await;
    }

    /// Write `content` to `<workspace>/<rel_path>`, creating parent directories
    /// as needed, and return the absolute path to the written file.
    ///
    /// For path- and directory-based `apply` tests (the stdin helpers cover the
    /// stdin mode). Commands run with `current_dir` set to the workspace, so a
    /// scenario may pass either the returned absolute path or `rel_path` itself
    /// to `apply`.
    pub fn write_manifest(&self, rel_path: &str, content: &str) -> std::path::PathBuf {
        let path = self.kamu().workspace_path().join(rel_path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, content).unwrap();
        path
    }

    /// Run a command with stdin, asserting success and optional stderr regexes.
    pub async fn assert_success_with_stdin<I, S>(
        &self,
        args: I,
        stdin: &str,
        expected: Option<&[&str]>,
    ) where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        self.kamu()
            .assert_success_command_execution_with_input(
                full,
                stdin.to_string(),
                None,
                expected.map(<[&str]>::to_vec),
            )
            .await;
    }

    /// Run a command with stdin, assert success, and return its stderr.
    ///
    /// For scenarios that must assert something is **absent** from the output —
    /// the regex list only expresses what must be present.
    pub async fn stderr_with_stdin<I, S>(&self, args: I, stdin: &str) -> String
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        let result = self
            .kamu()
            .execute_with_input(full, stdin.to_string())
            .await
            .success();

        String::from_utf8_lossy(&result.get_output().stderr).into_owned()
    }

    /// Run a command with stdin, asserting failure and optional stderr regexes.
    pub async fn assert_failure_with_stdin<I, S>(
        &self,
        args: I,
        stdin: &str,
        expected: Option<&[&str]>,
    ) where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        self.kamu()
            .assert_failure_command_execution_with_input(
                full,
                stdin.to_string(),
                None,
                expected.map(<[&str]>::to_vec),
            )
            .await;
    }

    /// Run a command (against the active context) and return raw stdout.
    pub async fn stdout<I, S>(&self, args: I) -> String
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        let result = self.kamu().execute(full).await.success();

        std::str::from_utf8(&result.get_output().stdout)
            .unwrap()
            .to_string()
    }

    /// Run a command and parse stdout as JSON.
    pub async fn stdout_json<I, S>(&self, args: I) -> serde_json::Value
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        let label = full.join(" ");
        let raw = self.stdout(full).await;

        serde_json::from_str(&raw)
            .unwrap_or_else(|e| panic!("`{label}` did not return JSON: {e}\n{raw}"))
    }

    /// Run a command, parse stdout as YAML, and convert it to a JSON value for
    /// ergonomic field assertions via `pointer`.
    pub async fn stdout_yaml_as_json<I, S>(&self, args: I) -> serde_json::Value
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        let label = full.join(" ");
        let raw = self.stdout(full).await;
        let yaml: serde_yaml::Value = serde_yaml::from_str(&raw)
            .unwrap_or_else(|e| panic!("`{label}` did not return YAML: {e}\n{raw}"));

        serde_json::to_value(yaml).unwrap_or_else(|e| {
            panic!("`{label}` YAML could not be converted to JSON value: {e}\n{raw}")
        })
    }

    /// Run a command (against the active context), assert success, and return
    /// raw stderr. Useful for commands whose status lines are stable but not
    /// emitted in a guaranteed order.
    pub async fn stderr<I, S>(&self, args: I) -> String
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let full = self.args(args);
        let result = self.kamu().execute(full).await.success();

        std::str::from_utf8(&result.get_output().stderr)
            .unwrap()
            .to_string()
    }

    /// Applies the manifest via stdin, asserting success
    pub async fn apply_manifest(&self, manifest: &str) {
        self.assert_success_with_stdin(["apply", "--stdin"], manifest, None)
            .await;
    }

    /// Apply a canonical `VariableSet` fixture via stdin, asserting success.
    pub async fn apply_variable_set(&self, name: &str, value: &str) {
        self.apply_manifest(&fixtures::variable_set_manifest_yaml(name, value))
            .await;
    }

    /// Apply a `VariableSet` fixture carrying a populated
    /// `labels`/`annotations` block via stdin, asserting success.
    pub async fn apply_variable_set_with_labels(&self, name: &str, value: &str) {
        self.apply_manifest(&fixtures::variable_set_manifest_yaml_with_labels(
            name, value,
        ))
        .await;
    }

    /// Apply a canonical `SecretSet` fixture via stdin, asserting success.
    ///
    /// The caller must wire the e2e fixture with
    /// `fixtures::SECRETS_ENCRYPTION_KAMU_CONFIG`; `SecretSet` encryption
    /// happens inside the CLI/API process that receives the command.
    pub async fn apply_secret_set(&self, name: &str, token: &str, password: &str) {
        self.apply_manifest(&fixtures::secret_set_manifest_yaml(name, token, password))
            .await;
    }

    /// Assert a resource is present in both `get <type> <name>` and
    /// `list <type>` outputs.
    pub async fn assert_resource_present(&self, type_selector: &str, name: &str) {
        let get_stdout = self
            .stdout([
                "get".to_string(),
                type_selector.to_string(),
                name.to_string(),
            ])
            .await;
        assert!(
            get_stdout.contains(name),
            "expected resource '{name}' to be present, but `get` output did not mention \
             it:\n{get_stdout}"
        );

        let list_stdout = self
            .stdout(["list".to_string(), type_selector.to_string()])
            .await;
        assert!(
            list_stdout.contains(name),
            "expected resource '{name}' present in `list {type_selector}`, but it did not \
             appear:\n{list_stdout}"
        );
    }

    /// Assert a resource is not present: `get <type> <name> --ignore-not-found`
    /// and `list <type>` do not show its name.
    pub async fn assert_resource_absent(&self, type_selector: &str, name: &str) {
        self.wait_until_not_shown(&["get", type_selector, name, "--ignore-not-found"], name)
            .await;
        self.wait_until_not_shown(&["list", type_selector], name)
            .await;
    }

    /// Waits until the output of the command does not mention `name`: a server
    /// cleans up after its response to the delete command, and shows the
    /// resource as `Deleting` until then
    pub async fn wait_until_not_shown<S: AsRef<str>>(&self, args: &[S], name: &str) {
        let args = args.iter().map(AsRef::as_ref).collect::<Vec<_>>();
        let mut stdout = String::new();
        for _ in 0..60 {
            stdout = self.stdout(args.iter().copied()).await;
            if !stdout.contains(name) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("`{}` still shows '{name}':\n{stdout}", args.join(" "));
    }

    /// Assert that the active resource context is exactly `local`.
    ///
    /// Uses `context list -o json`, which *explicitly* requests JSON (bare
    /// `context` only emits JSON as a non-TTY fallback — under a real terminal
    /// it renders a table, so parsing it would be format-fragile). Each entry
    /// carries a `Current` marker (`"*"` for the active context); we assert the
    /// active one is named exactly `local`. A substring match would be too
    /// loose, and matching all listed names would not isolate the active one.
    pub async fn assert_active_context_is_local(&self) {
        let stdout = self.stdout(["context", "list", "-o", "json"]).await;

        let contexts: serde_json::Value = serde_json::from_str(&stdout).unwrap_or_else(|e| {
            panic!("`context list -o json` did not return JSON: {e}\n{stdout}")
        });

        let active_names: Vec<&str> = contexts
            .as_array()
            .unwrap_or_else(|| panic!("`context list -o json` should be a JSON array:\n{stdout}"))
            .iter()
            .filter(|entry| entry.get("Current").and_then(|c| c.as_str()) == Some("*"))
            .filter_map(|entry| entry.get("Name").and_then(|n| n.as_str()))
            .collect();

        assert_eq!(
            active_names,
            ["local"],
            "exactly one context should be active and it should be `local`, got:\n{stdout}"
        );
    }

    /// Fetch a resource as JSON (`get <type> <name> -o json`) and extract its
    /// stable ID. Looks for a `id` field anywhere in the parsed document.
    pub async fn resource_id(&self, type_selector: &str, name: &str) -> String {
        self.get_one(["get", type_selector, name]).await.id()
    }

    /// Run `list <type> -o json` and return the sorted resource names.
    pub async fn list_names(&self, type_selector: &str) -> Vec<String> {
        self.list_names_with_labels(type_selector, &[]).await
    }

    /// Run `list <type> [-l <sel>]… -o json` and return the sorted resource
    /// names.
    ///
    /// Each entry in `label_selectors` becomes its own `-l` flag, so scenarios
    /// can exercise both the repeated-flag form and the comma-separated form a
    /// single entry allows.
    pub async fn list_names_with_labels(
        &self,
        type_selector: &str,
        label_selectors: &[&str],
    ) -> Vec<String> {
        let mut args = vec!["list".to_string(), type_selector.to_string()];
        for selector in label_selectors {
            args.push("-l".to_string());
            args.push((*selector).to_string());
        }
        args.push("-o".to_string());
        args.push("json".to_string());

        let label = args.join(" ");
        let doc = self.stdout_json(args).await;

        let mut names: Vec<String> = doc
            .as_array()
            .unwrap_or_else(|| panic!("`{label}` should be a JSON array:\n{doc}"))
            .iter()
            .map(|row| {
                row.get("Name")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_else(|| panic!("`{label}` row has no Name:\n{row}"))
                    .to_string()
            })
            .collect();
        names.sort();
        names
    }

    /// Run `list <target>… -o json` and return the sorted resource names.
    ///
    /// Unlike [`Self::list_names`], accepts several targets so multi-type
    /// listings can be exercised.
    pub async fn list_names_of(&self, targets: &[&str]) -> Vec<String> {
        let doc = self.list_json(targets).await;
        let label = format!("list {} -o json", targets.join(" "));

        let mut names: Vec<String> = doc
            .as_array()
            .unwrap_or_else(|| panic!("`{label}` should be a JSON array:\n{doc}"))
            .iter()
            .map(|row| {
                row.get("Name")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_else(|| panic!("`{label}` row has no Name:\n{row}"))
                    .to_string()
            })
            .collect();
        names.sort();
        names
    }

    /// Run `list <target>… -o json` and return the parsed document, which must
    /// be a single JSON array regardless of how many targets were given.
    pub async fn list_json(&self, targets: &[&str]) -> serde_json::Value {
        let mut args = vec!["list".to_string()];
        args.extend(targets.iter().map(ToString::to_string));
        args.push("-o".to_string());
        args.push("json".to_string());

        self.stdout_json(args).await
    }

    /// Run `list <args>… -o json` and return the name and phase of each
    /// resource, in order.
    pub async fn list_names_and_phases(&self, args: &[&str]) -> Vec<(String, String)> {
        let doc = self.list_json(args).await;
        let label = format!("list {} -o json", args.join(" "));

        doc.as_array()
            .unwrap_or_else(|| panic!("`{label}` should be a JSON array:\n{doc}"))
            .iter()
            .map(|row| {
                let column = |name: &str| {
                    row.get(name)
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_else(|| panic!("`{label}` row has no {name}:\n{row}"))
                        .to_string()
                };
                (column("Name"), column("Phase"))
            })
            .collect()
    }

    /// The column names a `list` invocation renders, in order.
    pub async fn list_columns(&self, targets: &[&str]) -> Vec<String> {
        let doc = self.list_json(targets).await;
        let label = format!("list {} -o json", targets.join(" "));

        let rows = doc
            .as_array()
            .unwrap_or_else(|| panic!("`{label}` should be a JSON array:\n{doc}"));
        let first = rows
            .first()
            .unwrap_or_else(|| panic!("`{label}` returned no rows, so it has no columns"));

        first
            .as_object()
            .unwrap_or_else(|| panic!("`{label}` row should be an object:\n{first}"))
            .keys()
            .cloned()
            .collect()
    }

    /// Return the `summary -o json` total count for a resource type.
    pub async fn summary_count(&self, type_selector: &str) -> u64 {
        let doc = self.stdout_json(["summary", "-o", "json"]).await;
        CliOutput::summary_count(&doc, "summary -o json", type_selector)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
