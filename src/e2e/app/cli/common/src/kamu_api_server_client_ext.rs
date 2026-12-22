// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fs::{read_dir, remove_file};
use std::str::FromStr;
use std::sync::LazyLock;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use http_common::comma_separated::CommaSeparatedSet;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_accounts_services::PREDEFINED_DEVICE_CODE_UUID;
use kamu_accounts_services::domain::DEFAULT_PASSWORD_STR;
use kamu_adapter_graphql::traits::ResponseExt;
use kamu_adapter_http::data::metadata_handler::{
    DatasetMetadataParams,
    DatasetMetadataResponse,
    Include as MetadataInclude,
};
use kamu_adapter_http::data::query_types::{QueryRequest, QueryResponse};
use kamu_adapter_http::data::verify_types::{VerifyRequest, VerifyResponse};
use kamu_adapter_http::general::{AccountResponse, DatasetInfoResponse, NodeInfoResponse};
use kamu_adapter_http::platform::{LoginRequestBody, PlatformFileUploadQuery, UploadContext};
use kamu_auth_rebac::AccountToDatasetRelation;
use kamu_flow_system::FlowID;
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;
use thiserror::Error;
use tokio_retry::Retry;
use tokio_retry::strategy::FixedInterval;

use crate::kamu_api_server_client::LoggedInUser;
use crate::{AccessToken, GraphQLResponseExt, KamuApiServerClient, RequestBody};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// <https://github.com/kamu-data/kamu-cli/blob/master/examples/leaderboard/player-scores.yaml>
pub const DATASET_ROOT_PLAYER_SCORES_SNAPSHOT_STR: &str = indoc::indoc!(
    r#"
    kind: DatasetSnapshot
    version: 1
    content:
      name: player-scores
      kind: Root
      metadata:
        - kind: AddPushSource
          sourceName: default
          read:
            kind: NdJson
            schema:
              fields:
                - name: match_time
                  type: Timestamp
                - name: match_id
                  type: Int64
                - name: player_id
                  type: String
                - name: score
                  type: Int64
          merge:
            kind: Ledger
            primaryKey:
              - match_id
              - player_id
        - kind: SetVocab
          eventTimeColumn: match_time
    "#
);

/// Based on <https://github.com/kamu-data/kamu-cli/blob/master/examples/leaderboard/leaderboard.yaml>
pub const DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT_STR: &str = indoc::indoc!(
    r#"
    kind: DatasetSnapshot
    version: 1
    content:
      name: leaderboard
      kind: Derivative
      metadata:
        - kind: SetTransform
          inputs:
            - datasetRef: player-scores
              alias: player_scores
          transform:
            kind: Sql
            engine: datafusion
            queries:
              - query: |
                  SELECT ROW_NUMBER() OVER (PARTITION BY 1 ORDER BY score DESC) AS place,
                         match_time,
                         match_id,
                         player_id,
                         score
                  FROM player_scores
                  LIMIT 2
        - kind: SetVocab
          eventTimeColumn: match_time
    "#
);

/// <https://github.com/kamu-data/kamu-cli/blob/master/examples/leaderboard/player-scores.yaml>
pub static DATASET_ROOT_PLAYER_SCORES_SNAPSHOT: LazyLock<String> = LazyLock::new(|| {
    DATASET_ROOT_PLAYER_SCORES_SNAPSHOT_STR
        .escape_default()
        .to_string()
});

pub static DATASET_ROOT_PLAYER_NAME: LazyLock<odf::DatasetName> =
    LazyLock::new(|| odf::DatasetName::new_unchecked("player-scores"));

/// <https://github.com/kamu-data/kamu-cli/blob/master/examples/leaderboard/leaderboard.yaml>
pub static DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT: LazyLock<String> = LazyLock::new(|| {
    DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT_STR
        .escape_default()
        .to_string()
});

pub static DATASET_DERIVATIVE_LEADERBOARD_NAME: LazyLock<odf::DatasetName> =
    LazyLock::new(|| odf::DatasetName::new_unchecked("leaderboard"));

/// The query of `DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT_STR`, for a
/// `SetTransform` that changes only the leaderboard's input
pub const DATASET_DERIVATIVE_LEADERBOARD_QUERY: &str =
    "SELECT ROW_NUMBER() OVER (PARTITION BY 1 ORDER BY score DESC) AS place, match_time, \
     match_id, player_id, score FROM player_scores LIMIT 2";

/// `SetTransform` event that replaces the leaderboard's transform with
/// `query`, reading `input_id` as `player_scores`
pub fn leaderboard_set_transform_event(input_id: &odf::DatasetID, query: &str) -> String {
    indoc::formatdoc!(
        r#"
        kind: MetadataEvent
        version: 1
        content:
          kind: SetTransform
          inputs:
            - datasetRef: {}
              alias: player_scores
          transform:
            kind: Sql
            engine: datafusion
            queries:
              - query: "{query}"
        "#,
        input_id.as_did_str()
    )
}

/// Root dataset `root-dataset`, polling CSV chunks of city populations from
/// the files matching `<chunks_glob>`
pub const DATASET_ROOT_CITY_POPULATION_SNAPSHOT_STR: &str = indoc::indoc!(
    r#"
    kind: DatasetSnapshot
    version: 1
    content:
      name: root-dataset
      kind: Root
      metadata:
        - kind: SetPollingSource
          fetch:
            kind: FilesGlob
            path: <chunks_glob>
          read:
            kind: Csv
            header: true
            schema:
              fields:
                - name: event_time
                  type: Timestamp
                - name: city
                  type: String
                - name: population
                  type: Int64
          merge:
            kind: Ledger
            primaryKey:
              - event_time
              - city
    "#
);

pub static DATASET_ROOT_CITY_POPULATION_SNAPSHOT: LazyLock<String> = LazyLock::new(|| {
    DATASET_ROOT_CITY_POPULATION_SNAPSHOT_STR
        .escape_default()
        .to_string()
});

/// Derived dataset `derived-dataset`, copying `root-dataset` with the
/// `DataFusion` engine
pub const DATASET_DERIVATIVE_CITY_POPULATION_SNAPSHOT_STR: &str = indoc::indoc!(
    r#"
    kind: DatasetSnapshot
    version: 1
    content:
      name: derived-dataset
      kind: Derivative
      metadata:
        - kind: SetTransform
          inputs:
            - datasetRef: root-dataset
              alias: root
          transform:
            kind: Sql
            engine: datafusion
            queries:
              - query: |
                  SELECT event_time, city, population FROM root
    "#
);

pub static DATASET_DERIVATIVE_CITY_POPULATION_SNAPSHOT: LazyLock<String> = LazyLock::new(|| {
    DATASET_DERIVATIVE_CITY_POPULATION_SNAPSHOT_STR
        .escape_default()
        .to_string()
});

/// Root dataset `dataset_name` appending CSV rows of `city` and `population`
/// from a polling source whose fetch step is the YAML flow mapping `fetch`
pub fn city_population_root_snapshot(dataset_name: &str, fetch: &str) -> String {
    indoc::formatdoc!(
        r#"
        kind: DatasetSnapshot
        version: 1
        content:
          name: {dataset_name}
          kind: Root
          metadata:
            - kind: SetPollingSource
              fetch: {fetch}
              read:
                kind: Csv
                header: true
                schema:
                  fields:
                    - name: city
                      type: String
                    - name: population
                      type: Int64
              merge:
                kind: Append
        "#
    )
}

pub static E2E_USER_ACCOUNT_NAME: LazyLock<odf::AccountName> =
    LazyLock::new(|| odf::AccountName::new_unchecked(E2E_USER_ACCOUNT_NAME_STR));

/// <https://raw.githubusercontent.com/kamu-data/kamu-cli/refs/heads/master/examples/leaderboard/data/1.ndjson>
pub const DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_1: &str = indoc::indoc!(
    r#"
    {"match_time": "2000-01-01", "match_id": 1, "player_id": "Alice", "score": 100}
    {"match_time": "2000-01-01", "match_id": 1, "player_id": "Bob", "score": 80}
    "#
);

/// <https://raw.githubusercontent.com/kamu-data/kamu-cli/refs/heads/master/examples/leaderboard/data/2.ndjson>
pub const DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2: &str = indoc::indoc!(
    r#"
    {"match_time": "2000-01-02", "match_id": 2, "player_id": "Alice", "score": 70}
    {"match_time": "2000-01-02", "match_id": 2, "player_id": "Charlie", "score": 90}
    "#
);

/// <https://raw.githubusercontent.com/kamu-data/kamu-cli/refs/heads/master/examples/leaderboard/data/3.ndjson>
pub const DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_3: &str = indoc::indoc!(
    r#"
    {"match_time": "2000-01-03", "match_id": 3, "player_id": "Bob", "score": 60}
    {"match_time": "2000-01-03", "match_id": 3, "player_id": "Charlie", "score": 110}
    "#
);

pub const DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_4: &str = indoc::indoc!(
    r#"
    {"match_time": "2000-01-04", "match_id": 4, "player_id": "Bob", "score": 120}
    {"match_time": "2000-01-04", "match_id": 4, "player_id": "Alice", "score": 50}
    "#
);

pub const E2E_USER_ACCOUNT_NAME_STR: &str = "e2e-user";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait]
pub trait KamuApiServerClientExt {
    fn account(&self) -> AccountApi<'_>;

    fn auth(&mut self) -> AuthApi<'_>;

    fn dataset(&self) -> DatasetApi<'_>;

    fn flow(&self) -> FlowApi<'_>;

    fn odf_core(&self) -> OdfCoreApi<'_>;

    fn odf_transfer(&self) -> OdfTransferApi<'_>;

    fn odf_query(&self) -> OdfQuery<'_>;

    fn search(&self) -> SearchApi<'_>;

    fn swagger(&self) -> SwaggerApi<'_>;

    fn system(&self) -> SystemApi<'_>;

    fn upload(&self) -> UploadApi<'_>;

    fn webhook(&self) -> WebhookApi<'_>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait]
impl KamuApiServerClientExt for KamuApiServerClient {
    fn account(&self) -> AccountApi<'_> {
        AccountApi { client: self }
    }

    fn auth(&mut self) -> AuthApi<'_> {
        AuthApi { client: self }
    }

    fn dataset(&self) -> DatasetApi<'_> {
        DatasetApi { client: self }
    }

    fn flow(&self) -> FlowApi<'_> {
        FlowApi { client: self }
    }

    fn odf_core(&self) -> OdfCoreApi<'_> {
        OdfCoreApi { client: self }
    }

    fn odf_transfer(&self) -> OdfTransferApi<'_> {
        OdfTransferApi { client: self }
    }

    fn odf_query(&self) -> OdfQuery<'_> {
        OdfQuery { client: self }
    }

    fn search(&self) -> SearchApi<'_> {
        SearchApi { client: self }
    }

    fn swagger(&self) -> SwaggerApi<'_> {
        SwaggerApi { client: self }
    }

    fn system(&self) -> SystemApi<'_> {
        SystemApi { client: self }
    }

    fn upload(&self) -> UploadApi<'_> {
        UploadApi { client: self }
    }

    fn webhook(&self) -> WebhookApi<'_> {
        WebhookApi { client: self }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Auth
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct AccountApi<'a> {
    client: &'a KamuApiServerClient,
}

impl AccountApi<'_> {
    pub async fn me(&self) -> Result<AccountResponse, AccountMeError> {
        let response = self
            .client
            .rest_api_call(Method::GET, "/accounts/me", None)
            .await;

        match response.status() {
            StatusCode::OK => Ok(response.json().await.int_err()?),
            StatusCode::UNAUTHORIZED => Err(AccountMeError::Unauthorized),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }

    pub async fn set_account_quota_bytes(&self, account_name: impl AsRef<str>, limit_bytes: u64) {
        let response = self
            .client
            .graphql_api_call_ex(
                async_graphql::Request::new(indoc::indoc!(
                    r#"
                    mutation ($accountName: AccountName!, $limitBytes: Int!) {
                      accounts {
                        byName(accountName: $accountName) {
                          quotas {
                            setAccountQuotas(quotas: { storage: { limitTotalBytes: $limitBytes } }) {
                              __typename
                              isSuccess
                            }
                          }
                        }
                      }
                    }
                    "#
                ))
                .variables(async_graphql::Variables::from_value(
                    async_graphql::value!({
                        "accountName": account_name.as_ref(),
                        "limitBytes": limit_bytes,
                    }),
                )),
            )
            .await;

        assert!(
            response.errors.is_empty(),
            "Setting account quota failed: {response:?}"
        );
        let data = response.data.into_json().unwrap();
        let is_success = data["accounts"]["byName"]["quotas"]["setAccountQuotas"]["isSuccess"]
            .as_bool()
            .unwrap_or(false);
        assert!(is_success, "Unexpected response: {data:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum AccountMeError {
    #[error("Unauthorized")]
    Unauthorized,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Auth
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct AuthApi<'a> {
    client: &'a mut KamuApiServerClient,
}

impl AuthApi<'_> {
    pub fn logged_account_id(&self) -> odf::AccountID {
        self.client
            .state
            .logged_in_user
            .as_ref()
            .map(|x| &x.account_id)
            .cloned()
            .expect("Not logged in")
    }

    pub fn set_logged_as(&mut self, token: AccessToken, account_id: odf::AccountID) {
        self.client.state.logged_in_user = Some(LoggedInUser { account_id, token });
    }

    pub fn logout(&mut self) {
        self.client.state.logged_in_user = None;
    }

    pub async fn login_as_kamu(&mut self) -> AccessToken {
        self.login_with_password("kamu", DEFAULT_PASSWORD_STR).await
    }

    pub async fn login_as_e2e_user(&mut self) -> AccessToken {
        self.login_with_password("e2e-user", "kamu.dev:e2e-user")
            .await
    }

    pub async fn login_as_e2e_user_with_device_code(&mut self) -> AccessToken {
        // We are using DummyOAuthGithub, so the loginCredentialsJson can be arbitrary
        self.login(
            indoc::indoc!(
                r#"
                mutation {
                  auth {
                    login(loginMethod: OAUTH_GITHUB, loginCredentialsJson: "", deviceCode: "<device_code>") {
                      accessToken
                      account {
                        id
                      }
                    }
                  }
                }
                "#,
            )
            .replace("<device_code>", &PREDEFINED_DEVICE_CODE_UUID.to_string())
            .as_str(),
        )
        .await
    }

    pub async fn login_with_password(&mut self, user: &str, password: &str) -> AccessToken {
        self.login(
            indoc::indoc!(
                r#"
                mutation {
                  auth {
                    login(loginMethod: PASSWORD, loginCredentialsJson: "{\"login\":\"<user>\",\"password\":\"<password>\"}") {
                      accessToken
                      account {
                        id
                      }
                    }
                  }
                }
                "#,
            )
            .replace("<user>", user)
            .replace("<password>", password)
            .as_str()
        ).await
    }

    pub async fn login_via_rest(
        &mut self,
        login_method: impl ToString,
        login_credentials_json: serde_json::Value,
    ) -> Result<(), LoginError> {
        let request_body = LoginRequestBody {
            login_method: login_method.to_string(),
            login_credentials_json: serde_json::to_string(&login_credentials_json).int_err()?,
        };
        let request_body_json = serde_json::to_value(request_body).int_err()?;
        let response = self
            .client
            .rest_api_call(
                Method::POST,
                "/platform/login",
                Some(RequestBody::Json(request_body_json)),
            )
            .await;

        match response.status() {
            StatusCode::OK => Ok(()),
            StatusCode::UNAUTHORIZED => Err(LoginError::Unauthorized),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }

    pub async fn token_validate(&self) -> Result<(), TokenValidateError> {
        let response = self
            .client
            .rest_api_call(Method::GET, "/platform/token/validate", None)
            .await;

        match response.status() {
            StatusCode::OK => Ok(()),
            StatusCode::UNAUTHORIZED => Err(TokenValidateError::Unauthorized),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }

    async fn login(&mut self, login_request: &str) -> AccessToken {
        let login_response = self
            .client
            .graphql_api_call(login_request, None)
            .await
            .data();
        let login_node = &login_response["auth"]["login"];

        let access_token = login_node["accessToken"]
            .as_str()
            .map(ToOwned::to_owned)
            .unwrap();
        let account_id = login_node["account"]["id"]
            .as_str()
            .map(|s| odf::AccountID::from_did_str(s).unwrap())
            .unwrap();

        self.client.state.logged_in_user = Some(LoggedInUser {
            account_id,
            token: access_token.clone(),
        });

        access_token
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum LoginError {
    #[error("Unauthorized")]
    Unauthorized,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
pub enum TokenValidateError {
    #[error("Unauthorized")]
    Unauthorized,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Dataset
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DatasetApi<'a> {
    client: &'a KamuApiServerClient,
}

impl DatasetApi<'_> {
    pub fn collaboration(&self) -> DatasetCollaborationApi<'_> {
        DatasetCollaborationApi {
            client: self.client,
        }
    }

    /// Used for Simple Transfer Protocol
    pub fn get_endpoint(&self, dataset_alias: &odf::DatasetAlias) -> Url {
        let node_url = self.client.get_base_url();
        let url = node_url
            .join(&self.client.dataset_path(dataset_alias))
            .unwrap();
        pretty_assertions::assert_eq!("http", url.scheme());
        url
    }

    /// Used for Smart Transfer Protocol
    pub fn get_odf_endpoint(&self, dataset_alias: &odf::DatasetAlias) -> Url {
        let node_url = self.client.get_odf_node_url();
        let url = node_url
            .join(&self.client.dataset_path(dataset_alias))
            .unwrap();
        pretty_assertions::assert_eq!("odf+http", url.scheme());
        url
    }

    pub async fn by_id(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetInfoResponse, DatasetByIdError> {
        let response = self
            .client
            .rest_api_call(Method::GET, &format!("datasets/{dataset_id}"), None)
            .await;

        match response.status() {
            StatusCode::OK => Ok(response.json().await.int_err()?),
            StatusCode::NOT_FOUND => Err(DatasetByIdError::NotFound),
            StatusCode::UNAUTHORIZED => Err(DatasetByIdError::Unauthorized),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }

    pub async fn create_empty_dataset(
        &self,
        dataset_kind: odf::DatasetKind,
        dataset_alias: &odf::DatasetAlias,
        dataset_visibility: &odf::DatasetVisibility,
    ) -> CreateDatasetResponse {
        let dataset_visibility_value = if dataset_visibility.is_public() {
            "PUBLIC"
        } else {
            "PRIVATE"
        };

        let create_response = self.client
            .graphql_api_call_ex(
                async_graphql::Request::new(indoc::indoc!(
                r#"
                mutation createEmptyDataset(
                        $datasetKind: DatasetKind!,
                        $datasetAlias: DatasetAlias!,
                        $datasetVisibility: DatasetVisibility!,
                    ) {
                        datasets {
                            createEmpty(datasetKind: $datasetKind, datasetAlias: $datasetAlias, datasetVisibility: $datasetVisibility) {
                                message
                                ... on CreateDatasetResultSuccess {
                                    dataset {
                                        id
                                        alias
                                    }
                                }
                            }
                        }
                    }
                "#,
            ))
            .variables(async_graphql::Variables::from_value(
                async_graphql::value!({
                    "datasetKind": <&str>::from(dataset_kind).to_uppercase(),
                    "datasetAlias": dataset_alias,
                    "datasetVisibility": dataset_visibility_value,
                }),
            )),
            )
            .await;

        let create_response_node =
            &create_response.data.into_json().unwrap()["datasets"]["createEmpty"];

        pretty_assertions::assert_eq!(Some("Success"), create_response_node["message"].as_str());

        let dataset_id_as_str = create_response_node["dataset"]["id"].as_str().unwrap();
        let alias_str = create_response_node["dataset"]["alias"].as_str().unwrap();
        let dataset_alias = alias_str.parse().unwrap();

        CreateDatasetResponse {
            dataset_id: odf::DatasetID::from_did_str(dataset_id_as_str).unwrap(),
            dataset_alias,
        }
    }

    pub async fn create_dataset(&self, dataset_snapshot_yaml: &str) -> CreateDatasetResponse {
        self.create_dataset_with_visibility(dataset_snapshot_yaml, odf::DatasetVisibility::Public)
            .await
    }

    pub async fn create_dataset_from_snapshot_with_visibility(
        &self,
        snapshot: odf::DatasetSnapshot,
        visibility: odf::DatasetVisibility,
    ) -> CreateDatasetResponse {
        let serialized_snapshot = odf::serde::yaml::YamlDatasetSnapshotSerializer
            .write_manifest_str(&snapshot)
            .unwrap()
            .escape_default()
            .to_string();

        self.create_dataset_with_visibility(&serialized_snapshot, visibility)
            .await
    }

    pub async fn create_dataset_with_visibility(
        &self,
        dataset_snapshot_yaml: &str,
        visibility: odf::DatasetVisibility,
    ) -> CreateDatasetResponse {
        let dataset_visibility_value = if visibility.is_public() {
            "PUBLIC"
        } else {
            "PRIVATE"
        };

        let create_response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    mutation {
                      datasets {
                        createFromSnapshot(snapshot: "<snapshot>", snapshotFormat: YAML, datasetVisibility: "<dataset_visibility_value>") {
                          message
                          ... on CreateDatasetResultSuccess {
                            dataset {
                              id
                              alias
                            }
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<snapshot>", dataset_snapshot_yaml)
                .replace("<dataset_visibility_value>", dataset_visibility_value)
                .as_str(),
                None,
            )
            .await
            .data();

        let create_response_node = &create_response["datasets"]["createFromSnapshot"];

        pretty_assertions::assert_eq!(Some("Success"), create_response_node["message"].as_str());

        let dataset_id_as_str = create_response_node["dataset"]["id"].as_str().unwrap();
        let alias_str = create_response_node["dataset"]["alias"].as_str().unwrap();
        let dataset_alias = alias_str.parse().unwrap();

        CreateDatasetResponse {
            dataset_id: odf::DatasetID::from_did_str(dataset_id_as_str).unwrap(),
            dataset_alias,
        }
    }

    pub async fn create_player_scores_dataset(&self) -> CreateDatasetResponse {
        self.create_dataset(&DATASET_ROOT_PLAYER_SCORES_SNAPSHOT)
            .await
    }

    pub async fn create_player_scores_dataset_with_data(&self) -> CreateDatasetResponse {
        let create_response = self.create_player_scores_dataset().await;

        self.ingest_data(
            &create_response.dataset_alias,
            RequestBody::NdJson(DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_1.into()),
        )
        .await;

        create_response
    }

    /// Ingests the second chunk of player scores, after the one of
    /// [`Self::create_player_scores_dataset_with_data`]
    pub async fn ingest_player_scores_chunk_2(&self, dataset_alias: &odf::DatasetAlias) {
        self.ingest_data(
            dataset_alias,
            RequestBody::NdJson(DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2.into()),
        )
        .await;
    }

    /// Loses the data files of the dataset, past the API
    pub fn delete_data_files(&self, dataset_id: &odf::DatasetID) {
        let data_dir = self
            .client
            .get_workspace_path()
            .join(".kamu/datasets")
            .join(dataset_id.as_multibase().to_stack_string())
            .join("data");
        for file in read_dir(data_dir).unwrap() {
            remove_file(file.unwrap().path()).unwrap();
        }
    }

    pub async fn create_leaderboard(&self) -> CreateDatasetResponse {
        self.create_dataset(&DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT)
            .await
    }

    pub async fn get_role(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<Option<AccountToDatasetRelation>, GetDatasetRoleError> {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byId(
                          datasetId: "<dataset_id>"
                        ) {
                          role
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .as_str(),
                None,
            )
            .await;

        match response {
            Ok(data) => {
                let dataset = &data["datasets"]["byId"];

                if dataset.is_null() {
                    return Err(GetDatasetRoleError::DatasetNotFound);
                }

                let role_node = &dataset["role"];

                if role_node.is_null() {
                    return Ok(None);
                }

                match role_node.as_str().unwrap() {
                    "READER" => Ok(Some(AccountToDatasetRelation::Reader)),
                    "EDITOR" => Ok(Some(AccountToDatasetRelation::Editor)),
                    "MAINTAINER" => Ok(Some(AccountToDatasetRelation::Maintainer)),
                    unexpected_role => Err(format!("Unexpected role: {unexpected_role}")
                        .int_err()
                        .into()),
                }
            }
            Err(errors) => {
                let first_error = errors.first().unwrap();
                let unexpected_message = first_error.message.as_str();

                Err(format!("Unexpected error message: {unexpected_message}")
                    .int_err()
                    .into())
            }
        }
    }

    pub async fn get_visibility(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<odf::DatasetVisibility, GetDatasetVisibilityError> {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byId(
                          datasetId: "<dataset_id>"
                        ) {
                          visibility {
                            __typename
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .as_str(),
                None,
            )
            .await;

        match response {
            Ok(data) => {
                let dataset = &data["datasets"]["byId"];

                if dataset.is_null() {
                    Err(GetDatasetVisibilityError::DatasetNotFound)
                } else {
                    let typename = dataset["visibility"]["__typename"].as_str().unwrap();

                    match typename {
                        "PublicDatasetVisibility" => Ok(odf::DatasetVisibility::Public),
                        "PrivateDatasetVisibility" => Ok(odf::DatasetVisibility::Private),
                        unexpected_typename => {
                            Err(format!("Unexpected typename: {unexpected_typename}")
                                .int_err()
                                .into())
                        }
                    }
                }
            }
            Err(errors) => {
                let first_error = errors.first().unwrap();
                let unexpected_message = first_error.message.as_str();

                Err(format!("Unexpected error message: {unexpected_message}")
                    .int_err()
                    .into())
            }
        }
    }

    pub async fn set_visibility(
        &self,
        dataset_id: &odf::DatasetID,
        dataset_visibility: odf::DatasetVisibility,
    ) -> Result<(), SetDatasetVisibilityError> {
        let visibility = match dataset_visibility {
            odf::DatasetVisibility::Private => "private: {}",
            odf::DatasetVisibility::Public => "public: { anonymousAvailable: false }",
        };
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    mutation {
                      datasets {
                        byId(
                          datasetId: "<dataset_id>"
                        ) {
                          setVisibility(visibility: { <dataset_visibility> }) {
                            message
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .replace("<dataset_visibility>", visibility)
                .as_str(),
                None,
            )
            .await;

        match response {
            Ok(response) => {
                if response["datasets"]["byId"].is_null() {
                    Err(SetDatasetVisibilityError::DatasetNotFound)
                } else {
                    Ok(())
                }
            }
            Err(errors) => {
                let first_error = errors.first().unwrap();
                let unexpected_message = first_error.message.as_str();

                match unexpected_message {
                    "Dataset access error" => Err(SetDatasetVisibilityError::Access),
                    unexpected_message => {
                        Err(format!("Unexpected error message: {unexpected_message}")
                            .int_err()
                            .into())
                    }
                }
            }
        }
    }

    pub async fn ingest_data(&self, dataset_alias: &odf::DatasetAlias, data: RequestBody) {
        let endpoint = format!("{}/ingest", self.client.dataset_path(dataset_alias));

        self.client
            .rest_api_call_assert(
                Method::POST,
                endpoint.as_str(),
                Some(data),
                StatusCode::OK,
                None,
            )
            .await;
    }

    /// Ingests data without asserting the outcome and returns the response
    /// status and body
    pub async fn ingest_data_status(
        &self,
        dataset_alias: &odf::DatasetAlias,
        data: RequestBody,
    ) -> (StatusCode, String) {
        let response = self
            .client
            .rest_api_call(
                Method::POST,
                &format!("{}/ingest", self.client.dataset_path(dataset_alias)),
                Some(data),
            )
            .await;
        let status = response.status();

        (status, response.text().await.unwrap())
    }

    /// Ingests the file of an upload and returns the response status
    pub async fn ingest_upload(
        &self,
        dataset_alias: &odf::DatasetAlias,
        upload_context: &UploadContext,
    ) -> StatusCode {
        let query_params =
            serde_urlencoded::to_string([("uploadToken", upload_context.upload_token.to_string())])
                .unwrap();

        self.client
            .rest_api_call(
                Method::POST,
                &format!(
                    "{}/ingest?{query_params}",
                    self.client.dataset_path(dataset_alias)
                ),
                None,
            )
            .await
            .status()
    }

    /// Advances the watermark without data; the new block carries the source
    /// state over
    pub async fn set_watermark(&self, dataset_id: &odf::DatasetID, watermark: DateTime<Utc>) {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    mutation {
                      datasets {
                        byId(datasetId: "<dataset_id>") {
                          setWatermark(watermark: "<watermark>") {
                            __typename
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .replace("<watermark>", &watermark.to_rfc3339())
                .as_str(),
                None,
            )
            .await
            .data();

        pretty_assertions::assert_eq!(
            "SetWatermarkUpdated",
            response["datasets"]["byId"]["setWatermark"]["__typename"]
                .as_str()
                .unwrap()
        );
    }

    pub async fn commit_event(&self, dataset_id: &odf::DatasetID, event_yaml: &str) {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    mutation ($event: String!) {
                      datasets {
                        byId(datasetId: "<dataset_id>") {
                          metadata {
                            chain {
                              commitEvent(event: $event, eventFormat: YAML) {
                                __typename
                                message
                              }
                            }
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .as_str(),
                Some(serde_json::json!({ "event": event_yaml })),
            )
            .await
            .data();

        pretty_assertions::assert_eq!(
            "CommitResultSuccess",
            response["datasets"]["byId"]["metadata"]["chain"]["commitEvent"]["__typename"]
                .as_str()
                .unwrap(),
            "{response}"
        );
    }

    pub async fn tail_data(&self, dataset_id: &odf::DatasetID) -> String {
        let tail_response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byId(
                          datasetId: "<dataset_id>"
                        ) {
                          data {
                            tail(dataFormat: "CSV") {
                              ... on DataQueryResultSuccess {
                                data {
                                  content
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .as_str(),
                None,
            )
            .await
            .data();

        tail_response["datasets"]["byId"]["data"]["tail"]["data"]["content"]
            .as_str()
            .map(ToOwned::to_owned)
            .unwrap()
    }

    /// Hashes of the dataset's blocks, in the order of [`Self::blocks`]
    pub async fn block_hashes(&self, dataset_id: &odf::DatasetID) -> Vec<odf::Multihash> {
        self.blocks(dataset_id).await.block_hashes()
    }

    pub async fn blocks(&self, dataset_id: &odf::DatasetID) -> DatasetBlocksResponse {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byId(datasetId: "<dataset_id>") {
                          metadata {
                            chain {
                              blocks {
                                edges {
                                  node {
                                    blockHash
                                    prevBlockHash
                                    systemTime
                                    sequenceNumber
                                    event {
                                      __typename
                                    }
                                  }
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    "#
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .as_str(),
                None,
            )
            .await
            .data();

        let blocks = response["datasets"]["byId"]["metadata"]["chain"]["blocks"]["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|edge_node| {
                let node = &edge_node["node"];

                let block_hash_as_str = node["blockHash"].as_str().unwrap();
                let maybe_prev_block_hash_as_str = node["prevBlockHash"].as_str();
                let system_time_as_str = node["systemTime"].as_str().unwrap();
                let sequence_number = node["sequenceNumber"].as_u64().unwrap();
                let event = match node["event"]["__typename"].as_str().unwrap() {
                    "AddData" => odf::metadata::MetadataEventTypeFlags::ADD_DATA,
                    "ExecuteTransform" => odf::metadata::MetadataEventTypeFlags::EXECUTE_TRANSFORM,
                    "Seed" => odf::metadata::MetadataEventTypeFlags::SEED,
                    "SetPollingSource" => odf::metadata::MetadataEventTypeFlags::SET_POLLING_SOURCE,
                    "SetTransform" => odf::metadata::MetadataEventTypeFlags::SET_TRANSFORM,
                    "SetVocab" => odf::metadata::MetadataEventTypeFlags::SET_VOCAB,
                    "SetAttachments" => odf::metadata::MetadataEventTypeFlags::SET_ATTACHMENTS,
                    "SetInfo" => odf::metadata::MetadataEventTypeFlags::SET_INFO,
                    "SetLicense" => odf::metadata::MetadataEventTypeFlags::SET_LICENSE,
                    "SetDataSchema" => odf::metadata::MetadataEventTypeFlags::SET_DATA_SCHEMA,
                    "AddPushSource" => odf::metadata::MetadataEventTypeFlags::ADD_PUSH_SOURCE,
                    "DisablePushSource" => {
                        odf::metadata::MetadataEventTypeFlags::DISABLE_PUSH_SOURCE
                    }
                    "DisablePollingSource" => {
                        odf::metadata::MetadataEventTypeFlags::DISABLE_POLLING_SOURCE
                    }
                    unexpected_event => panic!("Unexpected event type: {unexpected_event}"),
                };

                DatasetBlock {
                    block_hash: odf::Multihash::from_multibase(block_hash_as_str).unwrap(),
                    prev_block_hash: maybe_prev_block_hash_as_str
                        .map(|hash| odf::Multihash::from_multibase(hash).unwrap()),
                    system_time: system_time_as_str.parse().unwrap(),
                    sequence_number,
                    event,
                }
            })
            .collect::<Vec<_>>();

        DatasetBlocksResponse { blocks }
    }

    pub async fn by_account_name(&self, account_name: &odf::AccountName) -> Vec<AccountDataset> {
        let mut response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byAccountName(accountName: "<account_name>") {
                          nodes {
                            id
                            alias
                          }
                        }
                      }
                    }
                    "#
                )
                .replace("<account_name>", account_name)
                .as_str(),
                None,
            )
            .await
            .data();

        let mut result = response["datasets"]["byAccountName"]["nodes"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .map(|node| serde_json::from_value::<AccountDataset>(node.take()).unwrap())
            .collect::<Vec<_>>();

        result.sort_by(|left, right| left.alias.cmp(&right.alias));

        result
    }

    pub async fn dependencies(&self, dataset_id: &odf::DatasetID) -> DatasetDependencies {
        let mut response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byId(
                          datasetId: "<dataset_id>"
                        ) {
                          metadata {
                            currentUpstreamDependencies {
                              __typename
                              ... on DatasetAccessResultAccessible {
                                dataset {
                                  id
                                  alias
                                }
                              }
                              ... on DatasetAccessResultNotAccessible {
                                id
                                message
                              }
                            }
                            currentDownstreamDependencies {
                              __typename
                              ... on DatasetAccessResultAccessible {
                                dataset {
                                  id
                                  alias
                                }
                              }
                              ... on DatasetAccessResultNotAccessible {
                                id
                                message
                              }
                            }
                          }
                        }
                      }
                    }
                    "#
                )
                .replace(
                    "<dataset_id>",
                    dataset_id.as_did_str().to_stack_string().as_str(),
                )
                .as_str(),
                None,
            )
            .await
            .data();

        let metadata = &mut response["datasets"]["byId"]["metadata"];

        fn map_dependency(dependency: &mut serde_json::Value) -> DatasetDependency {
            let typename = dependency["__typename"].as_str().unwrap();

            match typename {
                "DatasetAccessResultAccessible" => {
                    let dataset = dependency["dataset"].take();

                    DatasetDependency::Resolved(
                        serde_json::from_value::<ResolvedDatasetDependency>(dataset).unwrap(),
                    )
                }
                "DatasetAccessResultNotAccessible" => DatasetDependency::Unresolved(
                    serde_json::from_value::<UnresolvedDatasetDependency>(dependency.take())
                        .unwrap(),
                ),
                unexpected_typename => {
                    unreachable!("Unexpected typename: {unexpected_typename}");
                }
            }
        }

        let mut upstream = metadata["currentUpstreamDependencies"]
            .as_array_mut()
            .map(|dependencies| {
                dependencies
                    .iter_mut()
                    .map(map_dependency)
                    .collect::<Vec<_>>()
            })
            .unwrap();
        let mut downstream = metadata["currentDownstreamDependencies"]
            .as_array_mut()
            .map(|dependencies| {
                dependencies
                    .iter_mut()
                    .map(map_dependency)
                    .collect::<Vec<_>>()
            })
            .unwrap();

        use std::cmp::Ordering;

        fn comparator(left: &DatasetDependency, right: &DatasetDependency) -> Ordering {
            match (left, right) {
                (DatasetDependency::Resolved(l), DatasetDependency::Resolved(r)) => {
                    l.alias.cmp(&r.alias)
                }
                (_, DatasetDependency::Resolved(_)) => Ordering::Less,
                (DatasetDependency::Resolved(_), _) => Ordering::Greater,
                _ => Ordering::Equal,
            }
        }

        upstream.sort_by(comparator);
        downstream.sort_by(comparator);

        DatasetDependencies {
            upstream,
            downstream,
        }
    }
}

pub struct DatasetCollaborationApi<'a> {
    client: &'a KamuApiServerClient,
}

impl DatasetCollaborationApi<'_> {
    pub async fn account_roles(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<AccountRolesResponse, DatasetCollaborationAccountRolesError> {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byId(datasetId: "<dataset_id>") {
                          collaboration {
                            accountRoles {
                              nodes {
                                account {
                                  id
                                  accountName
                                }
                                role
                              }
                            }
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .as_str(),
                None,
            )
            .await;

        match response {
            Ok(data) => {
                let dataset = &data["datasets"]["byId"];

                if dataset.is_null() {
                    return Err(DatasetCollaborationAccountRolesError::DatasetNotFound);
                }

                let nodes = dataset["collaboration"]["accountRoles"]["nodes"]
                    .as_array()
                    .unwrap();
                let mut accounts_with_roles = nodes
                    .iter()
                    .map(|node| {
                        let account_node = &node["account"];
                        let account_id = account_node["id"].as_str().unwrap();
                        let account_name = account_node["accountName"].as_str().unwrap();
                        let role = node["role"].as_str().unwrap();

                        AccountWithRole {
                            account_id: odf::AccountID::from_did_str(account_id).unwrap(),
                            account_name: odf::AccountName::from_str(account_name).unwrap(),
                            role: role.to_lowercase().parse().unwrap(),
                        }
                    })
                    .collect::<Vec<_>>();

                accounts_with_roles.sort_by(|a, b| a.account_name.cmp(&b.account_name));

                Ok(AccountRolesResponse {
                    accounts_with_roles,
                })
            }
            Err(errors) => {
                let first_error = errors.first().unwrap();
                let unexpected_message = first_error.message.as_str();

                match unexpected_message {
                    "Dataset access error" => Err(DatasetCollaborationAccountRolesError::Access),
                    unexpected_message => {
                        Err(format!("Unexpected error message: {unexpected_message}")
                            .int_err()
                            .into())
                    }
                }
            }
        }
    }

    pub async fn set_role(
        &self,
        dataset_id: &odf::DatasetID,
        account_id: &odf::AccountID,
        role: AccountToDatasetRelation,
    ) -> Result<(), DatasetCollaborationSetRoleError> {
        let role = match role {
            AccountToDatasetRelation::Reader => "READER",
            AccountToDatasetRelation::Editor => "EDITOR",
            AccountToDatasetRelation::Maintainer => "MAINTAINER",
        };
        let response = self
            .client
            .graphql_api_call_ex(
                async_graphql::Request::new(indoc::indoc!(
                    r#"
                    mutation ($dataset_id: DatasetID!, $account_id: AccountID!, $role: DatasetAccessRole!) {
                      datasets {
                        byId(datasetId: $dataset_id) {
                          collaboration {
                            setRole(accountId: $account_id, role: $role) {
                              __typename
                            }
                          }
                        }
                      }
                    }
                    "#,
                ))
                .variables(async_graphql::Variables::from_value(
                    async_graphql::value!({
                        "dataset_id": dataset_id.as_did_str().to_stack_string().as_str(),
                        "account_id": account_id.to_string(),
                        "role": role,
                    }),
                )),
            )
            .await;

        if response.is_ok() {
            let dataset = &response.into_json_data()["datasets"]["byId"];

            if dataset.is_null() {
                return Err(DatasetCollaborationSetRoleError::DatasetNotFound);
            }

            Ok(())
        } else {
            Err(
                format!("Unexpected error message: {:?}", response.error_messages())
                    .int_err()
                    .into(),
            )
        }
    }

    pub async fn unset_role(
        &self,
        dataset_id: &odf::DatasetID,
        account_ids: &[&odf::AccountID],
    ) -> Result<(), DatasetCollaborationUnsetRoleError> {
        let response = self
            .client
            .graphql_api_call(
                &indoc::indoc!(
                    r#"
                    mutation {
                      datasets {
                        byId(datasetId: "<dataset_id>") {
                          collaboration {
                            unsetRoles(accountIds: [<account_ids>]) {
                              __typename
                            }
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .replace(
                    "<account_ids>",
                    &account_ids
                        .iter()
                        .map(|id| format!("\"{id}\""))
                        .intersperse(",".to_string())
                        .collect::<String>(),
                ),
                None,
            )
            .await;

        match response {
            Ok(data) => {
                let dataset = &data["datasets"]["byId"];

                if dataset.is_null() {
                    return Err(DatasetCollaborationUnsetRoleError::DatasetNotFound);
                }

                Ok(())
            }
            Err(errors) => {
                let first_error = errors.first().unwrap();
                let unexpected_message = first_error.message.as_str();

                Err(format!("Unexpected error message: {unexpected_message}")
                    .int_err()
                    .into())
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct CreateDatasetResponse {
    pub dataset_id: odf::DatasetID,
    pub dataset_alias: odf::DatasetAlias,
}

#[derive(Debug)]
pub struct DatasetBlock {
    pub block_hash: odf::Multihash,
    pub prev_block_hash: Option<odf::Multihash>,
    pub system_time: DateTime<Utc>,
    pub sequence_number: u64,
    pub event: odf::metadata::MetadataEventTypeFlags,
}

#[derive(Debug)]
pub struct DatasetBlocksResponse {
    pub blocks: Vec<DatasetBlock>,
}

impl DatasetBlocksResponse {
    pub fn block_hashes(&self) -> Vec<odf::Multihash> {
        self.blocks.iter().map(|b| b.block_hash.clone()).collect()
    }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct AccountDataset {
    pub id: odf::DatasetID,
    pub alias: odf::DatasetAlias,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct ResolvedDatasetDependency {
    pub id: odf::DatasetID,
    pub alias: odf::DatasetAlias,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct UnresolvedDatasetDependency {
    pub id: odf::DatasetID,
    pub message: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DatasetDependency {
    Resolved(ResolvedDatasetDependency),
    Unresolved(UnresolvedDatasetDependency),
}

#[derive(Debug, PartialEq, Eq)]
pub struct DatasetDependencies {
    pub upstream: Vec<DatasetDependency>,
    pub downstream: Vec<DatasetDependency>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountWithRole {
    pub account_id: odf::AccountID,
    pub account_name: odf::AccountName,
    pub role: AccountToDatasetRelation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountRolesResponse {
    pub accounts_with_roles: Vec<AccountWithRole>,
}

impl AccountRolesResponse {
    pub fn new(accounts_with_roles: Vec<AccountWithRole>) -> Self {
        Self {
            accounts_with_roles,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum GetDatasetRoleError {
    #[error("Dataset not found")]
    DatasetNotFound,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PartialEq for GetDatasetRoleError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DatasetNotFound, Self::DatasetNotFound) => true,
            (Self::Internal(a), Self::Internal(b)) => a.reason().eq(&b.reason()),
            (_, _) => false,
        }
    }
}

impl Eq for GetDatasetRoleError {}

#[derive(Error, Debug)]
pub enum GetDatasetVisibilityError {
    #[error("Dataset not found")]
    DatasetNotFound,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PartialEq for GetDatasetVisibilityError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DatasetNotFound, Self::DatasetNotFound) => true,
            (Self::Internal(a), Self::Internal(b)) => a.reason().eq(&b.reason()),
            (_, _) => false,
        }
    }
}

impl Eq for GetDatasetVisibilityError {}

#[derive(Error, Debug)]
pub enum SetDatasetVisibilityError {
    #[error("Dataset not found")]
    DatasetNotFound,
    #[error("Access")]
    Access,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PartialEq for SetDatasetVisibilityError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DatasetNotFound, Self::DatasetNotFound) | (Self::Access, Self::Access) => true,
            (Self::Internal(a), Self::Internal(b)) => a.reason().eq(&b.reason()),
            (_, _) => false,
        }
    }
}

impl Eq for SetDatasetVisibilityError {}

#[derive(Error, Debug)]
pub enum DatasetByIdError {
    #[error("Unauthorized")]
    Unauthorized,
    #[error("Not found")]
    NotFound,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
pub enum DatasetCollaborationAccountRolesError {
    #[error("Dataset not found")]
    DatasetNotFound,
    #[error("Access")]
    Access,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PartialEq for DatasetCollaborationAccountRolesError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Access, Self::Access) | (Self::DatasetNotFound, Self::DatasetNotFound) => true,
            (Self::Internal(a), Self::Internal(b)) => a.reason().eq(&b.reason()),
            (_, _) => false,
        }
    }
}

impl Eq for DatasetCollaborationAccountRolesError {}

#[derive(Error, Debug)]
pub enum DatasetCollaborationSetRoleError {
    #[error("Dataset not found")]
    DatasetNotFound,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PartialEq for DatasetCollaborationSetRoleError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DatasetNotFound, Self::DatasetNotFound) => true,
            (Self::Internal(a), Self::Internal(b)) => a.reason().eq(&b.reason()),
            (_, _) => false,
        }
    }
}

impl Eq for DatasetCollaborationSetRoleError {}

#[derive(Error, Debug)]
pub enum DatasetCollaborationUnsetRoleError {
    #[error("Dataset not found")]
    DatasetNotFound,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PartialEq for DatasetCollaborationUnsetRoleError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DatasetNotFound, Self::DatasetNotFound) => true,
            (Self::Internal(a), Self::Internal(b)) => a.reason().eq(&b.reason()),
            (_, _) => false,
        }
    }
}

impl Eq for DatasetCollaborationUnsetRoleError {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Flow
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct FlowApi<'a> {
    client: &'a KamuApiServerClient,
}

impl FlowApi<'_> {
    async fn trigger_flow(
        &self,
        dataset_id: &odf::DatasetID,
        mutation_name: &str,
    ) -> FlowTriggerResponse {
        self.trigger_flow_with(dataset_id, mutation_name, "").await
    }

    /// `arguments` is the mutation's argument list with its parentheses, or
    /// empty
    async fn trigger_flow_with(
        &self,
        dataset_id: &odf::DatasetID,
        mutation_name: &str,
        arguments: &str,
    ) -> FlowTriggerResponse {
        let mutation = format!(
            r#"
            mutation {{
              datasets {{
                byId(datasetId: "<dataset_id>") {{
                  flows {{
                    runs {{
                      {mutation_name}{arguments} {{
                        message
                        ... on TriggerFlowSuccess {{
                          flow {{
                            flowId
                          }}
                        }}
                      }}
                    }}
                  }}
                }}
              }}
            }}
            "#
        )
        .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string());

        let response = self.client.graphql_api_call(&mutation, None).await.data();

        let trigger_node = &response["datasets"]["byId"]["flows"]["runs"][mutation_name];
        let message = trigger_node["message"].as_str().unwrap();

        if message == "Success" {
            let flow_id_as_str = trigger_node["flow"]["flowId"].as_str().unwrap();
            let flow_id = flow_id_as_str.parse::<u64>().unwrap();
            FlowTriggerResponse::Success(flow_id.into())
        } else {
            FlowTriggerResponse::Error(message.to_owned())
        }
    }

    /// Triggers a push of the dataset to `url`, with the bearer token at
    /// `API_TOKEN` of the secret set `secret_set` of the dataset's owner
    pub async fn trigger_push(
        &self,
        dataset_id: &odf::DatasetID,
        url: &str,
        secret_set: &str,
    ) -> FlowTriggerResponse {
        let arguments = format!(
            r#"(pushConfigInput: {{ destination: {{ url: "{url}", auth: {{ bearer: {{ token: {{ type: SECRET_SET, name: "{secret_set}", path: "API_TOKEN" }} }} }} }} }})"#
        );
        self.trigger_flow_with(dataset_id, "triggerPushFlow", &arguments)
            .await
    }

    /// Triggers a push flow, as [`Self::trigger_push`], and waits for it to
    /// finish
    pub async fn run_push(
        &self,
        dataset_id: &odf::DatasetID,
        url: &str,
        secret_set: &str,
    ) -> FlowSummary {
        let trigger_response = self.trigger_push(dataset_id, url, secret_set).await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    pub async fn trigger_ingest(&self, dataset_id: &odf::DatasetID) -> FlowTriggerResponse {
        self.trigger_flow(dataset_id, "triggerIngestFlow").await
    }

    /// Triggers an ingest flow and waits for it to finish
    pub async fn run_ingest(&self, dataset_id: &odf::DatasetID) -> FlowSummary {
        let trigger_response = self.trigger_ingest(dataset_id).await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    /// Triggers an ingest that fetches even a source without source state
    pub async fn trigger_ingest_fetching_uncacheable(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> FlowTriggerResponse {
        self.trigger_flow_with(
            dataset_id,
            "triggerIngestFlow",
            "(ingestConfigInput: { fetchUncacheable: true, fetchNextIteration: false })",
        )
        .await
    }

    /// Triggers an ingest that fetches even a source without source state, and
    /// waits for it to finish
    pub async fn run_ingest_fetching_uncacheable(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> FlowSummary {
        let trigger_response = self.trigger_ingest_fetching_uncacheable(dataset_id).await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    pub async fn trigger_transform(&self, dataset_id: &odf::DatasetID) -> FlowTriggerResponse {
        self.trigger_flow(dataset_id, "triggerTransformFlow").await
    }

    /// Triggers a transform flow and waits for it to finish
    pub async fn run_transform(&self, dataset_id: &odf::DatasetID) -> FlowSummary {
        let trigger_response = self.trigger_transform(dataset_id).await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    pub async fn trigger_compaction(&self, dataset_id: &odf::DatasetID) -> FlowTriggerResponse {
        self.trigger_flow(dataset_id, "triggerCompactionFlow").await
    }

    /// Triggers a compaction flow and waits for it to finish
    pub async fn run_compaction(&self, dataset_id: &odf::DatasetID) -> FlowSummary {
        let trigger_response = self.trigger_compaction(dataset_id).await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    pub async fn trigger_reset(&self, dataset_id: &odf::DatasetID) -> FlowTriggerResponse {
        self.trigger_flow(dataset_id, "triggerResetFlow").await
    }

    /// Triggers a reset flow and waits for it to finish
    pub async fn run_reset(&self, dataset_id: &odf::DatasetID) -> FlowSummary {
        let trigger_response = self.trigger_reset(dataset_id).await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    pub async fn trigger_reset_to_metadata_only(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> FlowTriggerResponse {
        self.trigger_flow(dataset_id, "triggerResetToMetadataFlow")
            .await
    }

    /// Triggers a reset to metadata only and waits for it to finish
    pub async fn run_reset_to_metadata_only(&self, dataset_id: &odf::DatasetID) -> FlowSummary {
        let trigger_response = self.trigger_reset_to_metadata_only(dataset_id).await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    /// Triggers a verify flow and waits for it to finish
    pub async fn run_verify(
        &self,
        dataset_id: &odf::DatasetID,
        replay_transform: bool,
    ) -> FlowSummary {
        let arguments = format!("(verifyConfigInput: {{ replayTransform: {replay_transform} }})");
        let trigger_response = self
            .trigger_flow_with(dataset_id, "triggerVerifyFlow", &arguments)
            .await;
        self.wait_for_triggered_flow(dataset_id, trigger_response)
            .await
    }

    /// Waits for the flow a trigger started to finish, whatever its outcome
    async fn wait_for_triggered_flow(
        &self,
        dataset_id: &odf::DatasetID,
        trigger_response: FlowTriggerResponse,
    ) -> FlowSummary {
        let flow_id = match trigger_response {
            FlowTriggerResponse::Success(flow_id) => flow_id.to_string(),
            FlowTriggerResponse::Error(message) => panic!("Flow was not triggered: {message}"),
        };

        self.wait_for_flow(dataset_id, |flow| {
            flow.flow_id == flow_id && flow.status == "FINISHED"
        })
        .await
    }

    pub async fn set_reactive_transform_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        for_breaking_change: &str,
    ) {
        self.set_trigger(
            dataset_id,
            "EXECUTE_TRANSFORM",
            &format!(
                "reactive: {{ forNewData: {{ immediate: {{ dummy: false }} }}, forBreakingChange: \
                 {for_breaking_change} }}"
            ),
        )
        .await;
    }

    /// Reactive trigger, which batches inputs until the given number of
    /// records or for the given number of hours
    pub async fn set_buffering_transform_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        min_records_to_await: u64,
        max_batching_interval_hours: u32,
    ) {
        self.set_trigger(
            dataset_id,
            "EXECUTE_TRANSFORM",
            &format!(
                "reactive: {{ forNewData: {{ buffering: {{ minRecordsToAwait: \
                 {min_records_to_await}, maxBatchingInterval: {{ every: \
                 {max_batching_interval_hours}, unit: HOURS }} }} }}, forBreakingChange: \
                 NO_ACTION }}"
            ),
        )
        .await;
    }

    pub async fn set_cron_ingest_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        cron_expression: &str,
    ) {
        self.set_trigger(
            dataset_id,
            "INGEST",
            &format!(r#"schedule: {{ cron5ComponentExpression: "{cron_expression}" }}"#),
        )
        .await;
    }

    async fn set_trigger(
        &self,
        dataset_id: &odf::DatasetID,
        dataset_flow_type: &str,
        trigger_rule_input: &str,
    ) {
        let mutation = indoc::indoc!(
            r#"
            mutation {
              datasets {
                byId(datasetId: "<dataset_id>") {
                  flows {
                    triggers {
                      setTrigger(
                        datasetFlowType: <dataset_flow_type>,
                        triggerRuleInput: { <trigger_rule_input> },
                        triggerStopPolicyInput: {
                          afterConsecutiveFailures: { maxFailures: 1 }
                        }
                      ) {
                        message
                      }
                    }
                  }
                }
              }
            }
            "#
        )
        .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
        .replace("<dataset_flow_type>", dataset_flow_type)
        .replace("<trigger_rule_input>", trigger_rule_input);

        let response = self.client.graphql_api_call(&mutation, None).await.data();

        pretty_assertions::assert_eq!(
            "Success",
            response["datasets"]["byId"]["flows"]["triggers"]["setTrigger"]["message"]
                .as_str()
                .unwrap()
        );
    }

    /// Ingest configuration with a fixed retry policy, retrying every minute
    pub async fn set_ingest_config(
        &self,
        dataset_id: &odf::DatasetID,
        fetch_uncacheable: bool,
        fetch_next_iteration: bool,
        retry_max_attempts: u32,
    ) {
        let mutation = indoc::indoc!(
            r#"
            mutation {
              datasets {
                byId(datasetId: "<dataset_id>") {
                  flows {
                    configs {
                      setIngestConfig(
                        ingestConfigInput: {
                          fetchUncacheable: <fetch_uncacheable>,
                          fetchNextIteration: <fetch_next_iteration>
                        },
                        retryPolicyInput: {
                          maxAttempts: <retry_max_attempts>,
                          minDelay: { every: 1, unit: MINUTES },
                          backoffType: FIXED
                        }
                      ) {
                        message
                      }
                    }
                  }
                }
              }
            }
            "#
        )
        .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
        .replace("<fetch_uncacheable>", &fetch_uncacheable.to_string())
        .replace("<fetch_next_iteration>", &fetch_next_iteration.to_string())
        .replace("<retry_max_attempts>", &retry_max_attempts.to_string());

        let response = self.client.graphql_api_call(&mutation, None).await.data();

        pretty_assertions::assert_eq!(
            "Success",
            response["datasets"]["byId"]["flows"]["configs"]["setIngestConfig"]["message"]
                .as_str()
                .unwrap()
        );
    }

    /// Waits until the dataset has a flow that satisfies the condition
    pub async fn wait_for_flow(
        &self,
        dataset_id: &odf::DatasetID,
        condition: impl Fn(&FlowSummary) -> bool,
    ) -> FlowSummary {
        let retry_strategy = FixedInterval::from_millis(500).take(60); // 30s

        Retry::start(retry_strategy, || async {
            self.list_flows(dataset_id)
                .await
                .into_iter()
                .find(&condition)
                .ok_or(())
        })
        .await
        .unwrap()
    }

    /// Waits until the dataset has a waiting flow that satisfies the
    /// condition: flows follow trigger and configuration changes
    /// asynchronously
    pub async fn wait_for_waiting_flow(
        &self,
        dataset_id: &odf::DatasetID,
        condition: impl Fn(&FlowSummary) -> bool,
    ) -> FlowSummary {
        self.wait_for_flow(dataset_id, |flow| {
            flow.status == "WAITING" && condition(flow)
        })
        .await
    }

    /// Waits for `expected_count` finished flows, advancing the frozen system
    /// time an hour per attempt so that each follow-up flow passes its
    /// throttling period
    pub async fn wait_finished_advancing_time(
        &self,
        dataset_id: &odf::DatasetID,
        expected_count: usize,
    ) -> Vec<FlowSummary> {
        let retry_strategy = FixedInterval::from_millis(1_000).take(59); // 1m

        let mut hours = 0;
        Retry::start(retry_strategy, || {
            hours += 1;
            let hours_after_start = hours;
            async move {
                let flows = self.list_flows(dataset_id).await;
                if flows.len() >= expected_count && flows.iter().all(|f| f.status == "FINISHED") {
                    return Ok(flows);
                }
                self.client
                    .e2e()
                    .advance_frozen_system_time(hours_after_start)
                    .await;
                Err(())
            }
        })
        .await
        .unwrap_or_else(|()| panic!("Expected {expected_count} finished flows"))
    }

    // Method to wait for a flow to finish
    // Args:
    // - dataset_id: The ID of the dataset to check
    // - expected_flow_count: The exact number of flows to wait for. Useful for testcases
    // where we have 2 or more flows for specific dataset which are triggered
    // asynchronously For most cases will be used 1
    pub async fn wait(&self, dataset_id: &odf::DatasetID, expected_flow_count: usize) {
        let retry_strategy = FixedInterval::from_millis(5_000).take(18); // 1m 30s

        Retry::start(retry_strategy, || async {
            let flows = self.list_flows(dataset_id).await;
            if flows.len() >= expected_flow_count
                && flows.iter().all(|flow| flow.status == "FINISHED")
            {
                Ok(())
            } else {
                Err(())
            }
        })
        .await
        .unwrap();
    }

    pub async fn list_flows(&self, dataset_id: &odf::DatasetID) -> Vec<FlowSummary> {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      datasets {
                        byId(datasetId: "<dataset_id>") {
                          flows {
                            runs {
                              listFlows {
                                edges {
                                  node {
                                    flowId
                                    description {
                                      __typename
                                      ... on FlowDescriptionDatasetExecuteTransform {
                                        transformResult {
                                          __typename
                                          ... on FlowDescriptionUpdateResultSuccess {
                                            numRecords
                                            updatedWatermark
                                          }
                                        }
                                      }
                                      ... on FlowDescriptionDatasetVerify {
                                        verifyResult {
                                          verifiedHead
                                          replayedTransform
                                        }
                                      }
                                    }
                                    status
                                    taskIds
                                    outcome {
                                      __typename
                                      ... on FlowFailedError {
                                        reason {
                                          ... on TaskFailureReasonGeneral {
                                            recoverable
                                          }
                                          ... on TaskFailureReasonVerificationFailed {
                                            problem
                                            blockHash
                                          }
                                        }
                                      }
                                    }
                                    startCondition {
                                      __typename
                                      ... on FlowStartConditionSchedule {
                                        wakeUpAt
                                      }
                                    }
                                    configSnapshot {
                                      ... on FlowConfigRuleIngest {
                                        fetchUncacheable
                                      }
                                    }
                                    retryPolicy {
                                      maxAttempts
                                    }
                                  }
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    "#
                )
                .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
                .as_str(),
                None,
            )
            .await
            .data();

        response["datasets"]["byId"]["flows"]["runs"]["listFlows"]["edges"]
            .as_array()
            .unwrap()
            .iter()
            .map(|edge| {
                let node = &edge["node"];
                FlowSummary {
                    flow_id: node["flowId"].as_str().unwrap().to_owned(),
                    description: node["description"]["__typename"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    status: node["status"].as_str().unwrap().to_owned(),
                    transform_result: node["description"]["transformResult"]["__typename"]
                        .as_str()
                        .map(ToOwned::to_owned),
                    transformed_records: node["description"]["transformResult"]["numRecords"]
                        .as_u64(),
                    updated_watermark: node["description"]["transformResult"]["updatedWatermark"]
                        .as_str()
                        .map(|watermark| DateTime::parse_from_rfc3339(watermark).unwrap().into()),
                    outcome: node["outcome"]["__typename"]
                        .as_str()
                        .map(ToOwned::to_owned),
                    verify_result: node["description"]["verifyResult"].clone(),
                    failure_reason: node["outcome"]["reason"].clone(),
                    failure_recoverable: node["outcome"]["reason"]["recoverable"].as_bool(),
                    task_ids: node["taskIds"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|task_id| task_id.as_str().unwrap().to_owned())
                        .collect(),
                    start_condition: node["startCondition"]["__typename"]
                        .as_str()
                        .map(ToOwned::to_owned),
                    wake_up_at: node["startCondition"]["wakeUpAt"]
                        .as_str()
                        .map(|wake_up_at| DateTime::parse_from_rfc3339(wake_up_at).unwrap().into()),
                    fetch_uncacheable: node["configSnapshot"]["fetchUncacheable"].as_bool(),
                    retry_max_attempts: node["retryPolicy"]["maxAttempts"].as_u64(),
                }
            })
            .collect()
    }

    /// Waits until the flow lists `expected_count` downstream flows: links are
    /// filled asynchronously after the flow completes
    pub async fn downstream_flows(
        &self,
        dataset_id: &odf::DatasetID,
        flow_id: FlowID,
        expected_count: usize,
    ) -> Vec<FlowDownstreamSummary> {
        let query = indoc::indoc!(
            r#"
            query {
              datasets {
                byId(datasetId: "<dataset_id>") {
                  flows {
                    runs {
                      getFlow(flowId: "<flow_id>") {
                        ... on GetFlowSuccess {
                          flow {
                            downstreamFlows {
                              flowId
                              datasetId
                              flow {
                                description {
                                  __typename
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
            "#
        )
        .replace("<dataset_id>", &dataset_id.as_did_str().to_stack_string())
        .replace("<flow_id>", &flow_id.to_string());

        let retry_strategy = FixedInterval::from_millis(500).take(60); // 30s

        Retry::start(retry_strategy, || async {
            let response = self.client.graphql_api_call(&query, None).await.data();

            let downstream_flows = response["datasets"]["byId"]["flows"]["runs"]["getFlow"]["flow"]
                ["downstreamFlows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|link| FlowDownstreamSummary {
                    flow_id: link["flowId"].as_str().unwrap().to_owned(),
                    dataset_id: link["datasetId"].as_str().map(ToOwned::to_owned),
                    description: link["flow"]["description"]["__typename"]
                        .as_str()
                        .map(ToOwned::to_owned),
                })
                .collect::<Vec<_>>();

            if downstream_flows.len() < expected_count {
                Err(())
            } else {
                Ok(downstream_flows)
            }
        })
        .await
        .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, PartialEq, Eq)]
pub struct FlowDownstreamSummary {
    pub flow_id: String,
    pub dataset_id: Option<String>,
    /// GraphQL type name of the flow description, if the caller may see the
    /// flow
    pub description: Option<String>,
}

#[derive(Debug)]
pub enum FlowTriggerResponse {
    Success(FlowID),
    Error(String),
}

#[derive(Debug)]
pub struct FlowSummary {
    pub flow_id: String,
    /// GraphQL type name of the flow description, identifying the flow type
    pub description: String,
    /// GraphQL type name of a transform flow's result, once it succeeded
    pub transform_result: Option<String>,
    pub transformed_records: Option<u64>,
    pub updated_watermark: Option<DateTime<Utc>>,
    pub status: String,
    /// GraphQL type name of the outcome, if the flow finished
    pub outcome: Option<String>,
    /// Result of a verify flow, null until it succeeds
    pub verify_result: serde_json::Value,
    /// Fields of the failure's type, null unless the flow failed
    pub failure_reason: serde_json::Value,
    pub failure_recoverable: Option<bool>,
    pub task_ids: Vec<String>,
    /// GraphQL type name of the start condition, if the flow waits for one
    pub start_condition: Option<String>,
    /// Planned wake up of a flow waiting for its schedule
    pub wake_up_at: Option<DateTime<Utc>>,
    /// Snapshot of an ingest configuration
    pub fetch_uncacheable: Option<bool>,
    pub retry_max_attempts: Option<u64>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: ODF, core
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct OdfCoreApi<'a> {
    client: &'a KamuApiServerClient,
}

impl OdfCoreApi<'_> {
    pub async fn info(&self) -> Result<NodeInfoResponse, InternalError> {
        let response = self.client.rest_api_call(Method::GET, "info", None).await;

        match response.status() {
            StatusCode::OK => response.json().await.int_err(),
            unexpected_status => panic!("Unexpected status: {unexpected_status}"),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: ODF, transfer
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct OdfTransferApi<'a> {
    client: &'a KamuApiServerClient,
}

impl OdfTransferApi<'_> {
    pub async fn head(&self, dataset_alias: &odf::DatasetAlias) -> odf::Multihash {
        self.metadata_block_hash_by_ref(dataset_alias, odf::BlockRef::Head)
            .await
            .unwrap()
    }

    pub async fn metadata_block_hash_by_ref(
        &self,
        dataset_alias: &odf::DatasetAlias,
        block_ref: odf::BlockRef,
    ) -> Result<odf::Multihash, MetadataBlockHashByRefError> {
        let response = self
            .client
            .rest_api_call(
                Method::GET,
                &format!(
                    "{}/refs/{block_ref}",
                    self.client.dataset_path(dataset_alias)
                ),
                None,
            )
            .await;

        match response.status() {
            StatusCode::OK => {
                let raw_response_body = response.text().await.int_err()?;
                Ok(odf::Multihash::from_multibase(&raw_response_body).int_err()?)
            }
            StatusCode::NOT_FOUND => Err(MetadataBlockHashByRefError::NotFound),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum MetadataBlockHashByRefError {
    #[error("Not found")]
    NotFound,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: ODF, query
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct OdfQuery<'a> {
    client: &'a KamuApiServerClient,
}

impl OdfQuery<'_> {
    /// The CSV rows of a successful query, without the header
    pub async fn query_rows(&self, query: &str) -> Vec<String> {
        let result = self.query(query).await.unwrap();
        result.lines().skip(1).map(ToOwned::to_owned).collect()
    }

    pub async fn query(&self, query: &str) -> Result<String, QueryError> {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      data {
                        query(
                          query: """
                          <query>
                          """,
                          queryDialect: SQL_DATA_FUSION,
                          dataFormat: CSV
                        ) {
                          __typename
                          ... on DataQueryResultSuccess {
                            data {
                              content
                            }
                          }
                          ... on DataQueryResultError {
                            errorKind
                            errorMessage
                          }
                        }
                      }
                    }
                    "#,
                )
                .replace("<query>", query)
                .as_str(),
                None,
            )
            .await
            .data();
        let query_node = &response["data"]["query"];

        match query_node["__typename"].as_str() {
            Some("DataQueryResultSuccess") => {
                let content = query_node["data"]["content"]
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap();

                Ok(content)
            }
            Some("DataQueryResultError") => {
                let kind = query_node["errorKind"]
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap();
                let message = query_node["errorMessage"]
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap();

                Err(QueryExecutionError {
                    error_kind: kind,
                    error_message: message,
                }
                .into())
            }
            unexpected_type_name => Err(format!("Unexpected __typename: {unexpected_type_name:?}")
                .int_err()
                .into()),
        }
    }

    pub async fn query_player_scores_dataset(&self) -> String {
        // Without unstable "offset" column
        self.query(indoc::indoc!(
            r#"
            SELECT op,
                   system_time,
                   match_time,
                   match_id,
                   player_id,
                   score
            FROM 'player-scores'
            ORDER BY match_id, score, player_id
            "#
        ))
        .await
        .unwrap()
    }

    pub async fn query_via_rest(
        &self,
        options: &QueryRequest,
    ) -> Result<QueryResponse, InternalError> {
        let request_body_json = serde_json::to_value(options).int_err()?;

        let response = self
            .client
            .rest_api_call(
                Method::POST,
                "/query",
                Some(RequestBody::Json(request_body_json)),
            )
            .await;

        match response.status() {
            StatusCode::OK => Ok(response.json().await.int_err()?),
            unexpected_status => {
                let message = response.text().await.int_err()?;

                Err(format!("Unexpected status: {unexpected_status}, message: {message}").int_err())
            }
        }
    }

    pub async fn verify(&self, options: VerifyRequest) -> Result<VerifyResponse, InternalError> {
        let request_body_json = serde_json::to_value(&options).int_err()?;

        let response = self
            .client
            .rest_api_call(
                Method::POST,
                "/verify",
                Some(RequestBody::Json(request_body_json)),
            )
            .await;

        match response.status() {
            StatusCode::OK => Ok(response.json().await.int_err()?),
            unexpected_status => {
                let message = response.text().await.int_err()?;

                Err(format!("Unexpected status: {unexpected_status}, message: {message}").int_err())
            }
        }
    }

    pub async fn metadata(
        &self,
        dataset_alias: &odf::DatasetAlias,
        maybe_include_events: Option<CommaSeparatedSet<MetadataInclude>>,
    ) -> Result<DatasetMetadataResponse, InternalError> {
        let include_events =
            maybe_include_events.unwrap_or_else(DatasetMetadataParams::default_include);
        let include_events_json = serde_json::to_value(include_events).int_err()?;
        let include_query_param_value = include_events_json
            .as_str()
            .ok_or_else(|| "Failed get JSON as string".int_err())?
            .trim_matches('"');

        let response = self
            .client
            .rest_api_call(
                Method::GET,
                &format!(
                    "{}/metadata?include={include_query_param_value}",
                    self.client.dataset_path(dataset_alias)
                ),
                None,
            )
            .await;

        let status = response.status();

        if status != StatusCode::OK {
            return Err(format!("Unexpected status: {status}").int_err());
        }

        response.json::<DatasetMetadataResponse>().await.int_err()
    }

    pub async fn tail(&self, dataset_alias: &odf::DatasetAlias) -> serde_json::Value {
        let response = self
            .client
            .rest_api_call(
                Method::GET,
                &format!("{}/tail", self.client.dataset_path(dataset_alias)),
                None,
            )
            .await;

        match response.status() {
            StatusCode::OK => response.json().await.unwrap(),
            StatusCode::NO_CONTENT => serde_json::Value::Null,
            unexpected_status => panic!("Unexpected status: {unexpected_status}"),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug, PartialEq)]
#[error("{self:?}")]
pub struct QueryExecutionError {
    pub error_kind: String,
    pub error_message: String,
}

#[derive(Error, Debug)]
pub enum QueryError {
    #[error(transparent)]
    ExecutionError(#[from] QueryExecutionError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PartialEq for QueryError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::ExecutionError(a), Self::ExecutionError(b)) => a.eq(b),
            (Self::Internal(a), Self::Internal(b)) => a.reason().eq(&b.reason()),
            (_, _) => false,
        }
    }
}

impl Eq for QueryError {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Search
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct SearchApi<'a> {
    client: &'a KamuApiServerClient,
}

impl SearchApi<'_> {
    pub async fn search(&self, query: &str) -> Vec<FoundDatasetItem> {
        let mut response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query {
                      search {
                        query(query: "<query>") {
                          nodes {
                            __typename
                            ... on Dataset {
                              id
                              alias
                            }
                          }
                        }
                      }
                    }
                    "#
                )
                .replace("<query>", query)
                .as_str(),
                None,
            )
            .await
            .data();

        let mut result = response["search"]["query"]["nodes"]
            .as_array_mut()
            .map(|nodes| {
                nodes
                    .iter_mut()
                    .map(|node| {
                        let typename = node["__typename"].as_str().unwrap();

                        pretty_assertions::assert_eq!("Dataset", typename);

                        serde_json::from_value::<FoundDatasetItem>(node.take()).unwrap()
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap();

        result.sort_by(|left, right| left.alias.cmp(&right.alias));

        result
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct FoundDatasetItem {
    pub id: odf::DatasetID,
    pub alias: odf::DatasetAlias,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Swagger
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct SwaggerApi<'a> {
    client: &'a KamuApiServerClient,
}

impl SwaggerApi<'_> {
    pub async fn main_page(&self) -> String {
        let response = self
            .client
            .rest_api_call(Method::GET, "/openapi", None)
            .await;

        pretty_assertions::assert_eq!(StatusCode::OK, response.status());

        response.text().await.unwrap()
    }

    pub async fn schema(&self) -> serde_json::Value {
        let response = self
            .client
            .rest_api_call(Method::GET, "/openapi.json", None)
            .await;

        pretty_assertions::assert_eq!(StatusCode::OK, response.status());

        response.json().await.unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: System
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct SystemApi<'a> {
    client: &'a KamuApiServerClient,
}

impl SystemApi<'_> {
    pub async fn metrics(&self) -> String {
        let response = self
            .client
            .rest_api_call(Method::GET, "system/metrics", None)
            .await;

        pretty_assertions::assert_eq!(StatusCode::OK, response.status());

        response.text().await.unwrap()
    }

    /// Waits until the metrics contain `expected`: background work may record
    /// its metrics after the server becomes ready
    pub async fn wait_for_metrics_containing(&self, expected: &str) {
        let retry_strategy = FixedInterval::from_millis(200).take(49); // 10s

        let result = Retry::start(retry_strategy, || async {
            let metrics = self.metrics().await;
            if metrics.contains(expected) {
                Ok(())
            } else {
                Err(metrics)
            }
        })
        .await;

        if let Err(metrics) = result {
            panic!("No '{expected}' in metrics:\n{metrics}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Upload
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct UploadApi<'a> {
    client: &'a KamuApiServerClient,
}

impl UploadApi<'_> {
    /// Prepares an upload of `file_data` and uploads it
    pub async fn prepare_and_upload(&self, file_name: &str, file_data: &str) -> UploadContext {
        let upload_context = self
            .prepare(PlatformFileUploadQuery {
                file_name: file_name.into(),
                content_length: file_data.len(),
                content_type: None,
            })
            .await
            .unwrap();
        self.upload_file(&upload_context, file_name, file_data)
            .await
            .unwrap();
        upload_context
    }

    pub async fn prepare(
        &self,
        options: PlatformFileUploadQuery,
    ) -> Result<UploadContext, UploadPrepareError> {
        let query_params = serde_urlencoded::to_string(options).int_err()?;

        let response = self
            .client
            .rest_api_call(
                Method::POST,
                &format!("/platform/file/upload/prepare?{query_params}"),
                None,
            )
            .await;

        match response.status() {
            StatusCode::OK => Ok(response.json().await.int_err()?),
            StatusCode::UNAUTHORIZED => Err(UploadPrepareError::Unauthorized),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }

    pub async fn upload_file(
        &self,
        upload_context: &UploadContext,
        file_name: &str,
        file_data: &str,
    ) -> Result<(), UploadFileError> {
        pretty_assertions::assert_eq!(true, upload_context.use_multipart);

        use reqwest::multipart::{Form, Part};

        let headers = convert_headers(&upload_context.headers);
        let form = Form::new().part(
            "file",
            Part::text(file_data.to_string())
                .file_name(file_name.to_string())
                .mime_str("text/plain")
                .int_err()?,
        );

        let response = reqwest::Client::new()
            .post(upload_context.upload_url.clone())
            .headers(headers)
            .multipart(form)
            .send()
            .await
            .int_err()?;

        match response.status() {
            StatusCode::OK => Ok(()),
            StatusCode::UNAUTHORIZED => Err(UploadFileError::Unauthorized),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }

    pub async fn get_file_content(
        &self,
        upload_context: &UploadContext,
    ) -> Result<String, UploadFileError> {
        let headers = convert_headers(&upload_context.headers);
        let response = reqwest::Client::new()
            .get(upload_context.upload_url.clone())
            .headers(headers)
            .send()
            .await
            .int_err()?;

        match response.status() {
            StatusCode::OK => Ok(response.text().await.int_err()?),
            StatusCode::UNAUTHORIZED => Err(UploadFileError::Unauthorized),
            unexpected_status => Err(format!("Unexpected status: {unexpected_status}")
                .int_err()
                .into()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum UploadPrepareError {
    #[error("Unauthorized")]
    Unauthorized,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
pub enum UploadFileError {
    #[error("Unauthorized")]
    Unauthorized,
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// API: Webhook
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct WebhookApi<'a> {
    client: &'a KamuApiServerClient,
}

impl WebhookApi<'_> {
    /// Subscribes the target URL to updates of the dataset. The server really
    /// delivers to it, so only loopback targets are accepted.
    pub async fn create_subscription(
        &self,
        dataset_id: &odf::DatasetID,
        target_url: &Url,
        label: &str,
    ) -> CreatedWebhookSubscription {
        let is_loopback_ip = target_url
            .host_str()
            .and_then(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .ok()
            })
            .is_some_and(|ip| ip.is_loopback());
        assert!(
            is_loopback_ip,
            "E2E webhooks must target a loopback IP, got: {target_url}"
        );

        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    mutation($datasetId: DatasetID!, $targetUrl: String!, $label: String!) {
                      datasets {
                        byId(datasetId: $datasetId) {
                          webhooks {
                            createSubscription(
                              input: {
                                targetUrl: $targetUrl
                                eventTypes: ["DATASET.REF.UPDATED"]
                                label: $label
                              }
                            ) {
                              message
                              ... on CreateWebhookSubscriptionResultSuccess {
                                subscriptionId
                                secret
                              }
                            }
                          }
                        }
                      }
                    }
                    "#
                ),
                Some(serde_json::json!({
                    "datasetId": dataset_id.to_string(),
                    "targetUrl": target_url.as_str(),
                    "label": label,
                })),
            )
            .await
            .data();

        let result = &response["datasets"]["byId"]["webhooks"]["createSubscription"];
        assert_eq!(result["message"], "Success", "{response:#}");

        CreatedWebhookSubscription {
            subscription_id: result["subscriptionId"].as_str().unwrap().to_owned(),
            secret: result["secret"].as_str().unwrap().to_owned(),
        }
    }

    /// Status of the subscription, such as `ENABLED` or `UNREACHABLE`
    pub async fn subscription_status(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: &str,
    ) -> String {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query($datasetId: DatasetID!, $subscriptionId: WebhookSubscriptionID!) {
                      datasets {
                        byId(datasetId: $datasetId) {
                          webhooks {
                            subscription(id: $subscriptionId) {
                              status
                            }
                          }
                        }
                      }
                    }
                    "#
                ),
                Some(serde_json::json!({
                    "datasetId": dataset_id.to_string(),
                    "subscriptionId": subscription_id,
                })),
            )
            .await
            .data();

        response["datasets"]["byId"]["webhooks"]["subscription"]["status"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    pub async fn reactivate_subscription(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: &str,
    ) {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    mutation($datasetId: DatasetID!, $subscriptionId: WebhookSubscriptionID!) {
                      datasets {
                        byId(datasetId: $datasetId) {
                          webhooks {
                            subscription(id: $subscriptionId) {
                              reactivate {
                                message
                              }
                            }
                          }
                        }
                      }
                    }
                    "#
                ),
                Some(serde_json::json!({
                    "datasetId": dataset_id.to_string(),
                    "subscriptionId": subscription_id,
                })),
            )
            .await
            .data();

        assert_eq!(
            response["datasets"]["byId"]["webhooks"]["subscription"]["reactivate"]["message"],
            "Success",
            "{response:#}"
        );
    }

    /// Replaces the signing secret and returns the new one
    pub async fn rotate_secret(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: &str,
    ) -> String {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    mutation($datasetId: DatasetID!, $subscriptionId: WebhookSubscriptionID!) {
                      datasets {
                        byId(datasetId: $datasetId) {
                          webhooks {
                            subscription(id: $subscriptionId) {
                              rotateSecret {
                                message
                                ... on RotateWebhookSubscriptionSecretSuccess {
                                  newSecret
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    "#
                ),
                Some(serde_json::json!({
                    "datasetId": dataset_id.to_string(),
                    "subscriptionId": subscription_id,
                })),
            )
            .await
            .data();

        let result = &response["datasets"]["byId"]["webhooks"]["subscription"]["rotateSecret"];
        assert_eq!(result["message"], "Success", "{response:#}");
        result["newSecret"].as_str().unwrap().to_owned()
    }

    /// Delivery flows of the subscription, newest first
    pub async fn list_flows(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: &str,
    ) -> Vec<WebhookFlowSummary> {
        let response = self
            .client
            .graphql_api_call(
                indoc::indoc!(
                    r#"
                    query($datasetId: DatasetID!, $subscriptionId: WebhookSubscriptionID!) {
                      datasets {
                        byId(datasetId: $datasetId) {
                          flows {
                            runs {
                              listFlows(
                                filters: {
                                  byProcessType: {
                                    webhooks: { subscriptionIds: [$subscriptionId] }
                                  }
                                }
                              ) {
                                nodes {
                                  status
                                  taskIds
                                  outcome {
                                    __typename
                                    ... on FlowFailedError {
                                      reason {
                                        ... on TaskFailureReasonWebhookDeliveryProblem {
                                          message
                                        }
                                      }
                                    }
                                  }
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    "#
                ),
                Some(serde_json::json!({
                    "datasetId": dataset_id.to_string(),
                    "subscriptionId": subscription_id,
                })),
            )
            .await
            .data();

        response["datasets"]["byId"]["flows"]["runs"]["listFlows"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|node| WebhookFlowSummary {
                status: node["status"].as_str().unwrap().to_owned(),
                task_count: node["taskIds"].as_array().unwrap().len(),
                outcome: node["outcome"]["__typename"]
                    .as_str()
                    .map(ToOwned::to_owned),
                failure_message: node["outcome"]["reason"]["message"]
                    .as_str()
                    .map(ToOwned::to_owned),
            })
            .collect()
    }

    /// Waits until the subscription has `expected_flow_count` delivery flows,
    /// all finished, and returns them newest first
    pub async fn wait_for_finished_flows(
        &self,
        dataset_id: &odf::DatasetID,
        subscription_id: &str,
        expected_flow_count: usize,
    ) -> Vec<WebhookFlowSummary> {
        let retry_strategy = FixedInterval::from_millis(500).take(60); // 30s

        Retry::start(retry_strategy, || async {
            let flows = self.list_flows(dataset_id, subscription_id).await;
            if flows.len() == expected_flow_count
                && flows.iter().all(|flow| flow.status == "FINISHED")
            {
                Ok(flows)
            } else {
                Err(())
            }
        })
        .await
        .unwrap_or_else(|()| panic!("Expected {expected_flow_count} finished webhook flows"))
    }
}

#[derive(Debug)]
pub struct CreatedWebhookSubscription {
    pub subscription_id: String,
    /// Key the deliveries are signed with, shown once
    pub secret: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct WebhookFlowSummary {
    pub status: String,
    /// Attempts made, retries included
    pub task_count: usize,
    /// GraphQL type name of the outcome, if the flow finished
    pub outcome: Option<String>,
    /// Message of a delivery problem, if the flow failed with one
    pub failure_message: Option<String>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Helpers
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn convert_headers(headers: &[(String, String)]) -> reqwest::header::HeaderMap {
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

    headers
        .iter()
        .fold(HeaderMap::new(), |mut acc, (header, value)| {
            acc.insert(
                HeaderName::from_str(header).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
            acc
        })
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
