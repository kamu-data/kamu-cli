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
    with_secrets_encryption(&format!(
        "{PRIVATE_DATESET_WORKSPACE_KAMU_CONFIG}  flowSystem: {{ awaitingStepSecs: 1, \
         mandatoryThrottlingPeriodSecs: 1 }}\n  backgroundAgents: {{ maxListeningTimeout: 1s }}\n"
    ))
}

fn with_secrets_encryption(config: &str) -> String {
    let (_, secrets_encryption) = SECRETS_ENCRYPTION_KAMU_CONFIG
        .split_once("content:\n")
        .unwrap();
    format!("{config}{secrets_encryption}")
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Alice, a maintainer, pushes her dataset to another node and pulls its new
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
        .apply_secret_set("remotes", &harness.remote_token, "unused")
        .await;

    alice
        .apply_sync_to("push", "player-scores", harness.remote_url(), "remotes")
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
            "only an administrator may sync with a 'file' URL",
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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The node of the test server runs the tasks, and a second node, started in a
/// workspace of its own, is their remote, where `e2e-user` owns the dataset
struct SyncTasksHarness {
    anonymous: KamuApiServerClient,
    alice: KamuApiServerClient,
    /// Logged in as `e2e-user`
    remote: KamuApiServerClient,
    remote_token: String,
    remote_alias: odf::DatasetAlias,
    remote_url: String,
    /// Files that a polling source of the remote reads
    remote_data_dir: tempfile::TempDir,
    _remote_process: KamuApiServerProcess,
    _remote_workspace: KamuCliPuppet,
}

impl SyncTasksHarness {
    /// Of a remote dataset named `dataset_name`, which alice's has as well
    async fn new(anonymous: &KamuApiServerClient, dataset_name: &str) -> Self {
        let [alice] = make_logged_clients(anonymous, ["alice"]).await;

        let remote_config = format!(
            "{MULTITENANT_KAMU_CONFIG_WITH_DEFAULT_USER}  flowSystem: {{ awaitingStepSecs: 1, \
             mandatoryThrottlingPeriodSecs: 1 }}\n  backgroundAgents: {{ maxListeningTimeout: 1s \
             }}\n"
        );
        let remote_workspace = KamuCliPuppet::new_workspace_tmp_with(
            NewWorkspaceOptions::builder()
                .is_multi_tenant(true)
                .kamu_config(remote_config)
                .build(),
        )
        .await;
        let remote_process = KamuApiServerProcess::start(&remote_workspace).await;
        let mut remote = remote_process.client().clone();
        let remote_token = remote.auth().login_as_e2e_user().await;
        let remote_alias = odf::DatasetAlias::new(
            Some(odf::AccountName::new_unchecked("e2e-user")),
            odf::DatasetName::new_unchecked(dataset_name),
        );
        let remote_url = remote.dataset().get_odf_endpoint(&remote_alias).to_string();

        Self {
            anonymous: anonymous.clone(),
            alice,
            remote,
            remote_token,
            remote_alias,
            remote_url,
            remote_data_dir: tempfile::tempdir().unwrap(),
            _remote_process: remote_process,
            _remote_workspace: remote_workspace,
        }
    }

    fn alice_alias(&self) -> odf::DatasetAlias {
        odf::DatasetAlias::new(
            Some(odf::AccountName::new_unchecked("alice")),
            self.remote_alias.dataset_name.clone(),
        )
    }

    fn remote_url(&self) -> &str {
        &self.remote_url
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
            .apply_secret_set("remotes", &self.remote_token, "unused")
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

        let [mut maintainer] = make_logged_clients(&self.anonymous, ["maintainer"]).await;
        self.alice
            .dataset()
            .collaboration()
            .set_role(
                &dataset_id,
                &maintainer.auth().logged_account_id(),
                AccountToDatasetRelation::Maintainer,
            )
            .await
            .unwrap();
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
    /// [`Self::remote_data_dir`]. A node starts ingest flows only of datasets
    /// with a polling source
    async fn create_remote_city_population(&self) -> odf::DatasetID {
        let fetch = format!(
            r#"{{ kind: FilesGlob, path: "{}/*.csv" }}"#,
            self.remote_data_dir.path().display()
        );
        let snapshot =
            city_population_root_snapshot(self.remote_alias.dataset_name.as_str(), &fetch);
        self.remote
            .dataset()
            .create_dataset(&snapshot.escape_default().to_string())
            .await
            .dataset_id
    }

    /// Ingests a row into the remote dataset, with an ingest flow there
    async fn ingest_into_remote_city_population(&self, remote_id: &odf::DatasetID, row: &str) {
        let file_name = format!("{}.csv", row.replace(',', "-"));
        write(
            self.remote_data_dir.path().join(file_name),
            format!("city,population\n{row}\n"),
        )
        .unwrap();
        self.remote.flow().run_ingest(remote_id).await;
    }

    async fn ingest_into_remote_player_scores(&self) {
        self.remote
            .dataset()
            .ingest_data(
                &self.remote_alias,
                RequestBody::NdJson(DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2.into()),
            )
            .await;
    }

    async fn local_head(&self, alias: &odf::DatasetAlias) -> odf::Multihash {
        self.alice.odf_transfer().head(alias).await
    }

    async fn remote_head(&self) -> odf::Multihash {
        self.remote.odf_transfer().head(&self.remote_alias).await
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
