// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::sync::{Arc, Mutex};

use axum::extract::Request;
use axum::response::{IntoResponse, Redirect, Response};
use http::{HeaderName, StatusCode};
use kamu::utils::smart_transfer_protocol::{SmartTransferProtocolClient, TransferOptions};
use kamu_adapter_http::SmartTransferProtocolClientWs;
use kamu_adapter_http::smart_protocol::messages::{
    ObjectFileReference,
    ObjectPullStrategy,
    ObjectType,
    PullObjectTransferStrategy,
    TransferUrl,
};
use kamu_adapter_http::smart_protocol::protocol_dataset_helper::dataset_import_object_file;
use kamu_core::{SyncError, SyncFromTarget, SyncResult, TenancyConfig};
use kamu_datasets::DatasetRegistryExt;
use pretty_assertions::assert_eq;
use url::Url;

use crate::harness::{
    ClientSideHarness,
    ClientSideHarnessOptions,
    ScriptedPushServer,
    ScriptedServerListener,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const NODE_TOKEN: &str = "node-token";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_http_requests_carry_only_the_given_credentials() {
    let server = CapturingServer::start().await;

    for (access, expected) in [
        (
            odf::dataset::RemoteAccess::node(),
            Credentials::authorization("Bearer node-token"),
        ),
        (
            odf::dataset::RemoteAccess::anonymous(),
            Credentials::default(),
        ),
        (
            odf::dataset::RemoteAccess::bearer("named-token").unwrap(),
            Credentials::authorization("Bearer named-token"),
        ),
        (
            odf::dataset::RemoteAccess::http_headers([RemoteAccessHarness::api_key("named-key")])
                .unwrap(),
            Credentials::api_key("named-key"),
        ),
    ] {
        for scheme in ["http", "odf+http"] {
            server.clear();
            RemoteAccessHarness::read_head(&server.url(scheme, "foo/"), &access).await;
            assert_eq!(server.credentials_of_requests(), vec![expected.clone()]);
        }

        server.clear();
        RemoteAccessHarness::smart_pull(&server.url("http", "foo/"), &access).await;
        assert_eq!(server.credentials_of_requests(), vec![expected]);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_s3_requests_are_signed_only_with_the_given_keys() {
    let server = CapturingServer::start().await;
    let url = server.url("s3+http", "bucket/foo/");

    RemoteAccessHarness::read_head(&url, &RemoteAccessHarness::signed_s3(None)).await;
    let authorization = server.credentials_of_requests()[0].authorization.clone();
    assert_matches!(authorization, Some(signature) if signature.contains("Credential=NAMEDKEY/"));

    for access in [
        odf::dataset::RemoteAccess::anonymous(),
        RemoteAccessHarness::unsigned_s3(),
    ] {
        server.clear();
        RemoteAccessHarness::read_head(&url, &access).await;
        assert_eq!(server.credentials_of_requests()[0], Credentials::default());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The endpoint of an S3 access replaces the store an `s3://` URL names
#[test_log::test(tokio::test)]
async fn test_s3_requests_go_to_the_endpoint_of_the_access() {
    let server = CapturingServer::start().await;
    let url = Url::parse("s3://bucket/foo/").unwrap();

    RemoteAccessHarness::read_head(
        &url,
        &RemoteAccessHarness::signed_s3(Some(server.endpoint())),
    )
    .await;
    let authorization = server.credentials_of_requests()[0].authorization.clone();
    assert_matches!(authorization, Some(signature) if signature.contains("Credential=NAMEDKEY/"));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An S3-compatible store is refused outside the addresses of an access,
/// whether the URL or the endpoint of the access names it
#[test_log::test(tokio::test)]
async fn test_restricted_access_refuses_an_s3_store_outside_its_addresses() {
    let server = CapturingServer::start().await;

    for (url, access) in [
        (
            server.url("s3+http", "bucket/foo/"),
            RemoteAccessHarness::unsigned_s3(),
        ),
        (
            Url::parse("s3://bucket/foo/").unwrap(),
            RemoteAccessHarness::signed_s3(Some(server.endpoint())),
        ),
    ] {
        assert_matches!(
            RemoteAccessHarness::open(&url, &access.within(odf::dataset::RemoteAddresses::Public))
                .await
                .map(|_| ()),
            Err(odf::dataset::BuildDatasetError::UnsupportedProtocol(_))
        );
    }
    assert_eq!(server.credentials_of_requests(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_credentials_refused_where_they_do_not_fit() {
    let server = CapturingServer::start().await;
    let s3_access = RemoteAccessHarness::unsigned_s3();
    let headers_access =
        odf::dataset::RemoteAccess::http_headers([RemoteAccessHarness::api_key("k")]).unwrap();

    for (url, access) in [
        (server.url("http", "foo/"), &s3_access),
        (server.url("s3+http", "bucket/foo/"), &headers_access),
        // What only this node can reach
        (
            Url::parse("file:///tmp/foo/").unwrap(),
            &odf::dataset::RemoteAccess::anonymous(),
        ),
        (Url::parse("ipns://k51qzi5uqu5d/").unwrap(), &headers_access),
    ] {
        assert_matches!(
            RemoteAccessHarness::open(&url, access).await.map(|_| ()),
            Err(odf::dataset::BuildDatasetError::UnsupportedProtocol(_))
        );
    }
    assert_eq!(server.credentials_of_requests(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `reqwest` drops `Authorization` only when the host or the port changes, so a
/// redirect to another server is not followed with any credentials
#[test_log::test(tokio::test)]
async fn test_credentials_never_follow_a_redirect_to_another_server() {
    let first = CapturingServer::start().await;
    let second = CapturingServer::start().await;
    first.redirect("/elsewhere/refs/head", second.url("http", "foo/refs/head"));
    first.redirect("/moved/refs/head", first.url("http", "foo/refs/head"));

    for (access, credentials) in [
        (
            odf::dataset::RemoteAccess::http_headers([RemoteAccessHarness::api_key("named-key")])
                .unwrap(),
            Credentials::api_key("named-key"),
        ),
        (
            odf::dataset::RemoteAccess::bearer("s3cret").unwrap(),
            Credentials::authorization("Bearer s3cret"),
        ),
        // Restricted addresses replace the redirect policy, which still keeps
        // the credentials on their server
        (
            odf::dataset::RemoteAccess::bearer("s3cret")
                .unwrap()
                .within(odf::dataset::RemoteAddresses::Loopback),
            Credentials::authorization("Bearer s3cret"),
        ),
    ] {
        first.clear();
        RemoteAccessHarness::read_head(&first.url("http", "elsewhere/"), &access).await;
        assert_eq!(second.credentials_of_requests(), vec![]);

        // Followed on the same server
        first.clear();
        RemoteAccessHarness::read_head(&first.url("http", "moved/"), &access).await;
        assert_eq!(first.credentials_of_requests(), vec![credentials; 2]);
    }

    // And without credentials
    RemoteAccessHarness::read_head(
        &first.url("http", "elsewhere/"),
        &odf::dataset::RemoteAccess::anonymous(),
    )
    .await;
    assert_eq!(
        second.credentials_of_requests(),
        vec![Credentials::default()]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An access restricted to some addresses reaches no other one, whether the
/// URL names it, a host name resolves to it, or a redirect leads to it
#[test_log::test(tokio::test)]
async fn test_restricted_access_reaches_only_its_addresses() {
    use odf::dataset::RemoteAddresses::{Loopback, Public};

    let server = CapturingServer::start().await;
    let other = CapturingServer::start().await;
    let public = odf::dataset::RemoteAccess::anonymous().within(Public);
    let loopback = odf::dataset::RemoteAccess::anonymous().within(Loopback);
    let unrestricted = odf::dataset::RemoteAccess::anonymous();

    assert_matches!(
        RemoteAccessHarness::open(&server.url("http", "foo/"), &public)
            .await
            .map(|_| ()),
        Err(odf::dataset::BuildDatasetError::UnsupportedProtocol(_))
    );

    let by_name = server.url_at("localhost", "http", "foo/");
    RemoteAccessHarness::read_head(&by_name, &public).await;
    RemoteAccessHarness::smart_pull(&by_name, &public).await;
    assert_eq!(server.credentials_of_requests(), vec![]);

    // The name reaches the server when nothing restricts the access
    RemoteAccessHarness::read_head(&by_name, &unrestricted).await;
    assert_eq!(
        server.credentials_of_requests(),
        vec![Credentials::default()]
    );

    // Connecting to `0.0.0.0` reaches this host, but it is not a loopback address
    server.clear();
    server.redirect(
        "/elsewhere/refs/head",
        other.url_at("0.0.0.0", "http", "foo/refs/head"),
    );
    RemoteAccessHarness::read_head(&server.url("http", "elsewhere/"), &loopback).await;
    assert_eq!(
        server.credentials_of_requests(),
        vec![Credentials::default()]
    );
    assert_eq!(other.credentials_of_requests(), vec![]);

    RemoteAccessHarness::read_head(&server.url("http", "elsewhere/"), &unrestricted).await;
    assert_eq!(
        other.credentials_of_requests(),
        vec![Credentials::default()]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// In a smart transfer the server chooses where each object is downloaded
/// from, which a restricted access checks as any other address
#[test_log::test(tokio::test)]
async fn test_restricted_access_refuses_a_server_supplied_url_outside_its_addresses() {
    let server = CapturingServer::start().await;
    let dataset = RemoteAccessHarness::open(
        &server.url("http", "foo/"),
        &odf::dataset::RemoteAccess::node(),
    )
    .await
    .unwrap();

    assert_matches!(
        RemoteAccessHarness::download(dataset.as_ref(), server.url("http", "object")).await,
        Err(SyncError::UnsupportedProtocol(_))
    );
    assert_matches!(
        RemoteAccessHarness::download(
            dataset.as_ref(),
            server.url_at("localhost", "http", "object")
        )
        .await,
        Err(_)
    );
    assert_eq!(server.credentials_of_requests(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// In a smart push the server chooses where each object is uploaded to, which
/// a restricted access checks as any other address
#[test_log::test(tokio::test)]
async fn test_restricted_access_refuses_a_server_supplied_upload_url_outside_its_addresses() {
    let upload_target = CapturingServer::start().await;
    // Connecting to `0.0.0.0` reaches this host, but it is not a loopback address
    let server =
        ScriptedPushServer::uploads_to(upload_target.url_at("0.0.0.0", "http", "uploads/")).await;
    let dataset_url = server.http_dataset_url("foo");
    tokio::spawn(server.run());
    let source = PushSource::with_data().await;

    assert_matches!(
        source
            .smart_push(
                &dataset_url,
                &odf::dataset::RemoteAccess::anonymous()
                    .within(odf::dataset::RemoteAddresses::Loopback),
            )
            .await,
        Err(SyncError::UnsupportedProtocol(_))
    );
    assert_eq!(upload_target.credentials_of_requests(), vec![]);

    // The upload reaches the target when nothing restricts the access
    assert_matches!(
        source
            .smart_push(&dataset_url, &odf::dataset::RemoteAccess::anonymous())
            .await,
        Err(_)
    );
    assert_ne!(upload_target.credentials_of_requests(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The credentials a request carried
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Credentials {
    authorization: Option<String>,
    api_key: Option<String>,
}

impl Credentials {
    fn authorization(value: &str) -> Self {
        Self {
            authorization: Some(value.to_string()),
            api_key: None,
        }
    }

    fn api_key(value: &str) -> Self {
        Self {
            authorization: None,
            api_key: Some(value.to_string()),
        }
    }

    fn of(request: &Request) -> Self {
        let header = |name: &str| {
            request
                .headers()
                .get(name)
                .map(|value| value.to_str().unwrap().to_string())
        };
        Self {
            authorization: header("authorization"),
            api_key: header("x-api-key"),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Answers every request with 404, or with a redirect set up for its path,
/// and records the credentials of each
#[derive(Clone)]
struct CapturingServer {
    base: Url,
    requests: Arc<Mutex<Vec<Credentials>>>,
    redirects: Arc<Mutex<Vec<(String, Url)>>>,
}

impl CapturingServer {
    async fn start() -> Self {
        let listener = ScriptedServerListener::bind().await;
        let server = Self {
            base: listener.http_url(""),
            requests: Arc::default(),
            redirects: Arc::default(),
        };
        let handler_server = server.clone();
        let router = axum::Router::new().fallback(move |request: Request| {
            let server = handler_server.clone();
            async move { server.answer(&request) }
        });
        tokio::spawn(listener.serve(router));
        server
    }

    fn answer(&self, request: &Request) -> Response {
        self.requests.lock().unwrap().push(Credentials::of(request));
        let redirects = self.redirects.lock().unwrap();
        match redirects
            .iter()
            .find(|(path, _)| path == request.uri().path())
        {
            Some((_, target)) => Redirect::temporary(target.as_str()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    fn redirect(&self, path: &str, target: Url) {
        self.redirects
            .lock()
            .unwrap()
            .push((path.to_string(), target));
    }

    fn url(&self, scheme: &str, path: &str) -> Url {
        let url = self.base.join(path).unwrap();
        Url::parse(&url.as_str().replacen("http", scheme, 1)).unwrap()
    }

    /// The URL with another host that reaches this server
    fn url_at(&self, host: &str, scheme: &str, path: &str) -> Url {
        let mut url = self.base.join(path).unwrap();
        url.set_host(Some(host)).unwrap();
        Url::parse(&url.as_str().replacen("http", scheme, 1)).unwrap()
    }

    /// The server as the endpoint of an S3-compatible store
    fn endpoint(&self) -> String {
        self.base.as_str().trim_end_matches('/').to_string()
    }

    fn credentials_of_requests(&self) -> Vec<Credentials> {
        self.requests.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.requests.lock().unwrap().clear();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Holds a token for every server
struct NodeTokens;

impl odf::dataset::OdfServerAccessTokenResolver for NodeTokens {
    fn resolve_odf_dataset_access_token(&self, _odf_dataset_http_url: &Url) -> Option<String> {
        Some(NODE_TOKEN.to_string())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Opens datasets and starts pulls with the dataset factory and the smart
/// protocol client of a node holding [`NodeTokens`]
struct RemoteAccessHarness;

impl RemoteAccessHarness {
    /// Signs with the `NAMEDKEY` key
    fn signed_s3(endpoint: Option<String>) -> odf::dataset::RemoteAccess {
        odf::dataset::RemoteAccess::s3(odf::dataset::S3Access {
            endpoint,
            region: Some("us-west-2".to_string()),
            keys: Some(odf::dataset::S3AccessKeys {
                access_key: "NAMEDKEY".to_string().into(),
                secret_key: "named-secret".to_string().into(),
            }),
        })
    }

    fn unsigned_s3() -> odf::dataset::RemoteAccess {
        odf::dataset::RemoteAccess::s3(odf::dataset::S3Access {
            endpoint: None,
            region: None,
            keys: None,
        })
    }

    /// Downloads an object from `url`, as a server would offer it, reaching
    /// only public addresses
    async fn download(dataset: &dyn odf::Dataset, url: Url) -> Result<(), SyncError> {
        let strategy = PullObjectTransferStrategy {
            object_file: ObjectFileReference {
                object_type: ObjectType::DataSlice,
                physical_hash: odf::Multihash::from_digest_sha3_256(b"object"),
                size: 6,
            },
            pull_strategy: ObjectPullStrategy::HttpDownload,
            download_from: TransferUrl {
                url,
                headers: Vec::new(),
                expires_at: None,
            },
        };
        dataset_import_object_file(dataset, strategy, odf::dataset::RemoteAddresses::Public).await
    }

    fn api_key(value: &str) -> (HeaderName, String) {
        (HeaderName::from_static("x-api-key"), value.to_string())
    }

    fn catalog() -> dill::Catalog {
        dill::CatalogBuilder::new()
            .add_value(NodeTokens)
            .bind::<dyn odf::dataset::OdfServerAccessTokenResolver, NodeTokens>()
            .add_value(odf::dataset::IpfsGateway::default())
            .add::<odf::dataset::DatasetFactoryImpl>()
            .add::<SmartTransferProtocolClientWs>()
            .build()
    }

    async fn open(
        url: &Url,
        access: &odf::dataset::RemoteAccess,
    ) -> Result<Arc<dyn odf::Dataset>, odf::dataset::BuildDatasetError> {
        Self::catalog()
            .get_one::<dyn odf::dataset::DatasetFactory>()
            .unwrap()
            .get_dataset_with_access(url, access, false)
            .await
    }

    /// Whatever the server answers
    async fn read_head(url: &Url, access: &odf::dataset::RemoteAccess) {
        let dataset = Self::open(url, access).await.unwrap();
        let _ = dataset
            .as_metadata_chain()
            .resolve_ref(&odf::BlockRef::Head)
            .await;
    }

    /// Fails, as the server knows no smart protocol
    async fn smart_pull(http_url: &Url, access: &odf::dataset::RemoteAccess) {
        let result = Self::catalog()
            .get_one::<dyn SmartTransferProtocolClient>()
            .unwrap()
            .pull_protocol_client_flow(
                http_url,
                access,
                &SyncFromTarget::New(odf::DatasetAlias::new(
                    None,
                    odf::DatasetName::new_unchecked("foo"),
                )),
                TransferOptions::default(),
            )
            .await;
        assert!(result.is_err());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A dataset with one data slice on a node, pushed with the smart protocol
/// client of [`RemoteAccessHarness`]
struct PushSource {
    dataset: Arc<dyn odf::Dataset>,
    head: odf::Multihash,
    _node: ClientSideHarness,
}

impl PushSource {
    async fn with_data() -> Self {
        let node = ClientSideHarness::new(ClientSideHarnessOptions {
            tenancy_config: TenancyConfig::SingleTenant,
            authenticated_remotely: false,
        })
        .await;
        let dataset_ref = node.create_root_dataset_with_data("foo").await;
        let resolved = node
            .dataset_registry()
            .get_dataset_by_ref(&dataset_ref)
            .await
            .unwrap();
        let dataset = (*resolved).clone();
        let head = dataset
            .as_metadata_chain()
            .resolve_ref(&odf::BlockRef::Head)
            .await
            .unwrap();
        Self {
            dataset,
            head,
            _node: node,
        }
    }

    /// Pushes the whole chain as a new dataset
    async fn smart_push(
        &self,
        http_url: &Url,
        access: &odf::dataset::RemoteAccess,
    ) -> Result<SyncResult, SyncError> {
        RemoteAccessHarness::catalog()
            .get_one::<dyn SmartTransferProtocolClient>()
            .unwrap()
            .push_protocol_client_flow(
                self.dataset.clone(),
                &self.head,
                http_url,
                access,
                None,
                TransferOptions::default(),
            )
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
