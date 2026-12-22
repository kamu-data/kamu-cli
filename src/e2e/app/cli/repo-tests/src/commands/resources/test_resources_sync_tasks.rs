// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fs::write;

use kamu_auth_rebac::AccountToDatasetRelation;
use kamu_cli_e2e_common::{
    CreateDatasetResponse,
    DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2,
    FlowTriggerResponse,
    KamuApiServerClient,
    KamuApiServerClientExt,
    KamuApiServerProcess,
    MULTITENANT_KAMU_CONFIG_WITH_DEFAULT_USER,
    RequestBody,
    city_population_root_snapshot,
};
use kamu_cli_puppet::extensions::KamuCliPuppetExt;
use kamu_cli_puppet::{KamuCliPuppet, NewWorkspaceOptions};
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::private_datasets::{
    PRIVATE_DATESET_WORKSPACE_KAMU_CONFIG,
    private_datasets_config_with_new_task_system,
    with_fast_flows,
};
use crate::resources::ResourceCtx;
use crate::resources::fixtures::SECRETS_ENCRYPTION_KAMU_CONFIG;
use crate::utils::make_logged_clients;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A node with alice and the other accounts of the private datasets scenarios,
/// whose flows run as `Task` resources and which encrypts secrets
pub fn sync_tasks_kamu_config() -> String {
    with_secrets_encryption(&private_datasets_config_with_new_task_system("Enforce"))
}

/// [`sync_tasks_kamu_config`] with flows in the legacy task system
pub fn sync_tasks_kamu_config_with_legacy_task_system() -> String {
    with_secrets_encryption(&with_fast_flows(
        PRIVATE_DATESET_WORKSPACE_KAMU_CONFIG,
        None,
    ))
}

fn with_secrets_encryption(config: &str) -> String {
    let (_, secrets_encryption) = SECRETS_ENCRYPTION_KAMU_CONFIG
        .split_once("content:\n")
        .unwrap();
    format!("{config}{secrets_encryption}")
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Alice, the owner, pushes her dataset to another node and pulls its new
/// data back, with a token from a secret set of her own. Without the token, the
/// remote does not show her the dataset, and she may not use a local address
pub async fn test_resources_sync_tasks_use_credentials_of_their_spec(
    anonymous: KamuApiServerClient,
) {
    let harness = SyncTasksHarness::new(&anonymous, "player-scores").await;
    let alice = harness.login_as_alice().await;
    let CreateDatasetResponse { dataset_alias, .. } = harness
        .alice
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let local_head = harness.local_head(&dataset_alias).await;
    alice
        .apply_secret_set("remotes", &harness.remote.token, "unused")
        .await;

    alice
        .apply_sync_to(
            "push",
            "player-scores",
            harness.remote_url(),
            Some("remotes"),
        )
        .await;
    let pushed = alice.wait_full_outcome("push").await;

    SyncTasksHarness::assert_synced(&pushed, None, &local_head);
    assert_eq!(harness.remote_head().await, local_head);

    harness.ingest_into_remote_player_scores().await;
    let remote_head = harness.remote_head().await;
    alice
        .apply_sync_from(
            "pull",
            "player-scores",
            harness.remote_url(),
            Some("remotes"),
        )
        .await;
    let pulled = alice.wait_full_outcome("pull").await;

    SyncTasksHarness::assert_synced(&pulled, Some(&local_head), &remote_head);
    assert_eq!(harness.local_head(&dataset_alias).await, remote_head);

    alice
        .apply_sync_from("anonymous", "player-scores", harness.remote_url(), None)
        .await;
    let anonymous_pull = alice.wait_full_outcome("anonymous").await;

    assert_eq!(anonymous_pull["kind"], "Failed", "{anonymous_pull:#}");
    assert_eq!(anonymous_pull["recoverable"], false, "{anonymous_pull:#}");

    alice
        .assert_sync_to_refused(
            "player-scores",
            "file:///tmp/player-scores/",
            "a 'file' URL may reach what only the node may use",
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An ingest flow of a dataset pulled from another node pulls its new data with
/// a `SyncFrom` task, which leaves it at the remote's head
pub async fn test_resources_sync_from_task_serves_ingest_flow_of_pulled_dataset(
    anonymous: KamuApiServerClient,
) {
    let harness = SyncTasksHarness::new(&anonymous, "city-population").await;
    let remote_id = harness.create_remote_city_population().await;
    harness
        .ingest_into_remote_city_population(&remote_id, "A,1000")
        .await;
    let dataset_id = harness.pull_as_alice(&anonymous).await;

    harness
        .ingest_into_remote_city_population(&remote_id, "B,2000")
        .await;
    let flow = harness.alice.flow().run_ingest(&dataset_id).await;

    assert_eq!(flow.outcome.as_deref(), Some("FlowSuccessResult"));
    assert_eq!(
        harness.local_head(&harness.alice_alias()).await,
        harness.remote_head().await
    );
    harness
        .login_as_alice()
        .await
        .assert_dataset_tasks("city-population", "SyncFrom", &["Success"])
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A push flow of alice's dataset pushes it with a `SyncTo` task
pub async fn test_resources_push_flow_uses_a_secret_of_the_owner(anonymous: KamuApiServerClient) {
    let harness = SyncTasksHarness::new(&anonymous, "player-scores").await;

    harness.assert_push_flow_uses_owners_secret().await;

    harness
        .login_as_alice()
        .await
        .assert_dataset_tasks("player-scores", "SyncTo", &["Success"])
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_resources_push_flow_uses_a_secret_of_the_owner_in_legacy_task_system(
    anonymous: KamuApiServerClient,
) {
    let harness = SyncTasksHarness::new(&anonymous, "player-scores").await;

    harness.assert_push_flow_uses_owners_secret().await;
}

/// The node's own token for the remote, which `kamu login` stored, serves the
/// syncs of an administrator. The syncs of a maintainer that name no `auth` send
/// no token, so the remote refuses the push and hides its private dataset
pub async fn test_resources_sync_tasks_of_maintainer_send_no_stored_token(kamu: KamuCliPuppet) {
    let remote = RemoteNode::start("player-scores").await;
    remote.store_token_in(&kamu).await;
    let node = KamuApiServerProcess::start(&kamu).await;
    let harness = SyncTasksHarness::with_remote(node.client(), remote).await;
    let CreateDatasetResponse {
        dataset_id,
        dataset_alias,
    } = harness
        .alice
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let local_head = harness.local_head(&dataset_alias).await;
    let target = dataset_alias.to_string();
    harness.maintainer_of(&dataset_id).await;
    let maintainer = ResourceCtx::login(node.client(), "maintainer").await;
    let admin = ResourceCtx::login(node.client(), "admin").await;
    // Tasks land in the account of their target's owner
    let alice = harness.login_as_alice().await;

    maintainer
        .apply_sync_to("maintainer-push", &target, harness.remote_url(), None)
        .await;
    let refused_push = alice.wait_full_outcome("maintainer-push").await;

    assert_eq!(
        refused_push["message"], "The remote refused access to the dataset",
        "{refused_push:#}"
    );

    admin
        .apply_sync_to("admin-push", &target, harness.remote_url(), None)
        .await;
    let pushed = alice.wait_full_outcome("admin-push").await;

    SyncTasksHarness::assert_synced(&pushed, None, &local_head);
    assert_eq!(harness.remote_head().await, local_head);

    maintainer
        .apply_sync_from("maintainer-pull", &target, harness.remote_url(), None)
        .await;
    let refused_pull = alice.wait_full_outcome("maintainer-pull").await;

    assert_eq!(
        refused_pull["message"], "The remote dataset does not exist",
        "{refused_pull:#}"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Alice's node runs the tasks, and a [`RemoteNode`] is their remote
struct SyncTasksHarness {
    anonymous: KamuApiServerClient,
    alice: KamuApiServerClient,
    remote: RemoteNode,
}

impl SyncTasksHarness {
    /// Of a remote dataset named `dataset_name`, which alice's has as well
    async fn new(anonymous: &KamuApiServerClient, dataset_name: &str) -> Self {
        Self::with_remote(anonymous, RemoteNode::start(dataset_name).await).await
    }

    /// Alice's node is the one `anonymous` calls
    async fn with_remote(anonymous: &KamuApiServerClient, remote: RemoteNode) -> Self {
        let [alice] = make_logged_clients(anonymous, ["alice"]).await;

        Self {
            anonymous: anonymous.clone(),
            alice,
            remote,
        }
    }

    fn alice_alias(&self) -> odf::DatasetAlias {
        odf::DatasetAlias::new(
            Some(odf::AccountName::new_unchecked("alice")),
            self.remote.alias.dataset_name.clone(),
        )
    }

    fn remote_url(&self) -> &str {
        &self.remote.url
    }

    /// Alice pushes her dataset with a push flow and a token from her own
    /// secret set. A maintainer of the dataset may not name her set
    async fn assert_push_flow_uses_owners_secret(&self) {
        let CreateDatasetResponse {
            dataset_id,
            dataset_alias,
        } = self
            .alice
            .dataset()
            .create_player_scores_dataset_with_data()
            .await;
        self.login_as_alice()
            .await
            .apply_secret_set("remotes", &self.remote.token, "unused")
            .await;

        let flow = self
            .alice
            .flow()
            .run_push(&dataset_id, self.remote_url(), "remotes")
            .await;

        assert_eq!(flow.outcome.as_deref(), Some("FlowSuccessResult"));
        assert_eq!(
            self.remote_head().await,
            self.local_head(&dataset_alias).await
        );

        let maintainer = self.maintainer_of(&dataset_id).await;
        let refused = maintainer
            .flow()
            .trigger_push(&dataset_id, self.remote_url(), "remotes")
            .await;
        let FlowTriggerResponse::Error(message) = refused else {
            panic!("A maintainer pushed with the owner's token");
        };
        assert!(message.contains("'remotes'"), "{message}");
    }

    async fn login_as_alice(&self) -> ResourceCtx {
        ResourceCtx::login(&self.anonymous, "alice").await
    }

    /// The `maintainer` account, made a maintainer of alice's dataset
    async fn maintainer_of(&self, dataset_id: &odf::DatasetID) -> KamuApiServerClient {
        let [mut maintainer] = make_logged_clients(&self.anonymous, ["maintainer"]).await;
        self.alice
            .dataset()
            .collaboration()
            .set_role(
                dataset_id,
                &maintainer.auth().logged_account_id(),
                AccountToDatasetRelation::Maintainer,
            )
            .await
            .unwrap();
        maintainer
    }

    /// Pulls the remote dataset into alice's account with `kamu pull` in the
    /// workspace of the test server, which gives it the remote as a pull alias
    async fn pull_as_alice(&self, anonymous: &KamuApiServerClient) -> odf::DatasetID {
        let alias = self.alice_alias();
        let mut kamu = KamuCliPuppet::new(anonymous.get_workspace_path());
        kamu.set_account(alias.account_name.clone());
        kamu.execute([
            "pull",
            self.remote_url(),
            "--as",
            alias.dataset_name.as_str(),
        ])
        .await
        .success();
        kamu.get_dataset_id(&alias.dataset_name).await
    }

    /// The remote dataset, with a polling source of the CSV files in
    /// [`RemoteNode::data_dir`]. A node starts ingest flows only of datasets
    /// with a polling source
    async fn create_remote_city_population(&self) -> odf::DatasetID {
        let fetch = format!(
            r#"{{ kind: FilesGlob, path: "{}/*.csv" }}"#,
            self.remote.data_dir.path().display()
        );
        let snapshot =
            city_population_root_snapshot(self.remote.alias.dataset_name.as_str(), &fetch);
        self.remote
            .client
            .dataset()
            .create_dataset(&snapshot.escape_default().to_string())
            .await
            .dataset_id
    }

    /// Ingests a row into the remote dataset, with an ingest flow there
    async fn ingest_into_remote_city_population(&self, remote_id: &odf::DatasetID, row: &str) {
        let file_name = format!("{}.csv", row.replace(',', "-"));
        write(
            self.remote.data_dir.path().join(file_name),
            format!("city,population\n{row}\n"),
        )
        .unwrap();
        self.remote.client.flow().run_ingest(remote_id).await;
    }

    async fn ingest_into_remote_player_scores(&self) {
        self.remote
            .client
            .dataset()
            .ingest_data(
                &self.remote.alias,
                RequestBody::NdJson(DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2.into()),
            )
            .await;
    }

    async fn local_head(&self, alias: &odf::DatasetAlias) -> odf::Multihash {
        self.alice.odf_transfer().head(alias).await
    }

    async fn remote_head(&self) -> odf::Multihash {
        self.remote
            .client
            .odf_transfer()
            .head(&self.remote.alias)
            .await
    }

    /// The task succeeded, and its result shows the heads before and after
    fn assert_synced(
        outcome: &serde_json::Value,
        old_head: Option<&odf::Multihash>,
        new_head: &odf::Multihash,
    ) {
        assert_eq!(outcome["kind"], "Success", "{outcome:#}");
        let result = &outcome["result"];
        assert_eq!(result["kind"], "SyncResult", "{outcome:#}");
        assert_eq!(
            result["oldBlockHash"],
            json!(old_head.map(ToString::to_string)),
            "{outcome:#}"
        );
        assert_eq!(result["newBlockHash"], new_head.to_string(), "{outcome:#}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A node started in a workspace of its own, where `e2e-user` owns the remote
/// dataset
struct RemoteNode {
    /// Logged in as `e2e-user`
    client: KamuApiServerClient,
    token: String,
    alias: odf::DatasetAlias,
    url: String,
    /// Files that a polling source of the remote reads
    data_dir: tempfile::TempDir,
    _process: KamuApiServerProcess,
    _workspace: KamuCliPuppet,
}

impl RemoteNode {
    /// Of a remote dataset named `dataset_name`
    async fn start(dataset_name: &str) -> Self {
        let config = with_fast_flows(MULTITENANT_KAMU_CONFIG_WITH_DEFAULT_USER, None);
        let workspace = KamuCliPuppet::new_workspace_tmp_with(
            NewWorkspaceOptions::builder()
                .is_multi_tenant(true)
                .kamu_config(config)
                .build(),
        )
        .await;
        let process = KamuApiServerProcess::start(&workspace).await;
        let mut client = process.client().clone();
        let token = client.auth().login_as_e2e_user().await;
        let alias = odf::DatasetAlias::new(
            Some(odf::AccountName::new_unchecked("e2e-user")),
            odf::DatasetName::new_unchecked(dataset_name),
        );
        let url = client.dataset().get_odf_endpoint(&alias).to_string();

        Self {
            client,
            token,
            alias,
            url,
            data_dir: tempfile::tempdir().unwrap(),
            _process: process,
            _workspace: workspace,
        }
    }

    /// Stores the token of `e2e-user` in the workspace of `kamu`, whose node
    /// reads it when it starts
    async fn store_token_in(&self, kamu: &KamuCliPuppet) {
        kamu.execute([
            "login",
            self.client.get_base_url().as_str(),
            "--access-token",
            &self.token,
            "--skip-add-repo",
        ])
        .await
        .success();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
