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
use kamu_core::SyncFromTarget;
use pretty_assertions::assert_eq;
use url::Url;

use crate::harness::ScriptedServerListener;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const NODE_TOKEN: &str = "node-token";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_http_requests_carry_only_the_given_credentials() {
    let server = CapturingServer::start().await;

    for (access, expected) in [
        (
            odf::dataset::RemoteAccess::Node,
            Credentials::authorization("Bearer node-token"),
        ),
        (
            odf::dataset::RemoteAccess::Anonymous,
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

    let keys = odf::dataset::RemoteAccess::S3(odf::dataset::S3Access {
        endpoint: None,
        region: Some("us-west-2".to_string()),
        keys: Some(odf::dataset::S3AccessKeys {
            access_key: "NAMEDKEY".to_string().into(),
            secret_key: "named-secret".to_string().into(),
        }),
    });
    RemoteAccessHarness::read_head(&url, &keys).await;
    let authorization = server.credentials_of_requests()[0].authorization.clone();
    assert_matches!(authorization, Some(signature) if signature.contains("Credential=NAMEDKEY/"));

    for access in [
        odf::dataset::RemoteAccess::Anonymous,
        RemoteAccessHarness::unsigned_s3(),
    ] {
        server.clear();
        RemoteAccessHarness::read_head(&url, &access).await;
        assert_eq!(server.credentials_of_requests()[0], Credentials::default());
    }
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
            &odf::dataset::RemoteAccess::Anonymous,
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
/// redirect that leaves the origin is not followed with any credentials
#[test_log::test(tokio::test)]
async fn test_credentials_never_follow_a_redirect_to_another_origin() {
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
        &odf::dataset::RemoteAccess::Anonymous,
    )
    .await;
    assert_eq!(
        second.credentials_of_requests(),
        vec![Credentials::default()]
    );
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
    fn unsigned_s3() -> odf::dataset::RemoteAccess {
        odf::dataset::RemoteAccess::S3(odf::dataset::S3Access {
            endpoint: None,
            region: None,
            keys: None,
        })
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
