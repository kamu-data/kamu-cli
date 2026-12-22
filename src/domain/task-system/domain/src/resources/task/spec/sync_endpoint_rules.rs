// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use thiserror::Error;
use url::Url;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Which remote datasets and credentials a sync task may use. Every reader of
/// a task sees its spec, so the URL holds no secret. An administrator may use
/// any address the node supports; anyone else only those of other servers,
/// as the others reach what only the node may use, such as its disk, and only
/// at the network addresses of [`SyncAddressConfig`](crate::SyncAddressConfig).
/// No task pushes to IPFS: an `ipns` push publishes under a key of the node,
/// and an `ipfs` address changes with every update
pub struct SyncEndpointRules;

impl SyncEndpointRules {
    const HTTP_SCHEMES: [&str; 4] = ["odf+http", "odf+https", "http", "https"];
    /// Plain HTTP storage, which is read-only
    const READ_ONLY_SCHEMES: [&str; 2] = ["http", "https"];
    const S3_SCHEMES: [&str; 3] = ["s3", "s3+http", "s3+https"];
    const IPFS_SCHEMES: [&str; 2] = ["ipfs", "ipns"];

    /// The URL of an endpoint that its principal may use. `may_use_node_addresses`
    /// allows the addresses that reach what only the node may use
    pub fn check(
        url: &str,
        maybe_auth: Option<&odf::metadata::tasks::SyncAuth>,
        may_use_node_addresses: bool,
        direction: SyncDirection,
    ) -> Result<Url, SyncEndpointRejection> {
        let url = Url::parse(url).map_err(|_| {
            SyncEndpointRejection::new(format!("'{url}' is not a valid URL of a remote dataset"))
        })?;
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(SyncEndpointRejection::new(
                "the URL of a remote dataset must not hold a user name, a password, a query or a \
                 fragment, as every reader of the task sees it; name a secret in 'auth' instead",
            ));
        }

        let scheme = url.scheme();
        if direction == SyncDirection::Push && Self::IPFS_SCHEMES.contains(&scheme) {
            return Err(SyncEndpointRejection::new(format!(
                "a task cannot push to a '{scheme}' URL"
            )));
        }
        if direction == SyncDirection::Push && Self::READ_ONLY_SCHEMES.contains(&scheme) {
            return Err(SyncEndpointRejection::new(format!(
                "a '{scheme}' URL is read-only; push to 'odf+{scheme}' instead"
            )));
        }
        let is_http = Self::HTTP_SCHEMES.contains(&scheme);
        let is_s3 = Self::S3_SCHEMES.contains(&scheme);
        if !may_use_node_addresses && !is_http && !is_s3 {
            return Err(SyncEndpointRejection::new(format!(
                "a '{scheme}' URL may reach what only the node may use, such as its disk; this \
                 sync may use {}",
                Self::HTTP_SCHEMES
                    .iter()
                    .filter(|scheme| {
                        direction == SyncDirection::Pull
                            || !Self::READ_ONLY_SCHEMES.contains(scheme)
                    })
                    .chain(&Self::S3_SCHEMES)
                    .map(|scheme| format!("'{scheme}'"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        if is_s3 {
            Self::check_s3_url(&url)?;
        }

        if let Some(auth) = maybe_auth {
            Self::check_auth(auth, scheme, is_http, is_s3)?;
        }
        Ok(url)
    }

    /// Refuses an endpoint whose hosts are outside `addresses`: the host of
    /// `url`, or of the S3-compatible store that `auth` names. A host name is
    /// resolved; one that does not resolve passes unless only loopback
    /// addresses are allowed, as the client of the transfer checks every
    /// address it connects to. Expects an endpoint that [`Self::check`]
    /// accepted
    pub async fn check_hosts(
        url: &Url,
        maybe_auth: Option<&odf::metadata::tasks::SyncAuth>,
        addresses: odf::dataset::RemoteAddresses,
    ) -> Result<(), SyncEndpointRejection> {
        use odf::metadata::tasks::SyncAuth;

        let maybe_host_url = match url.scheme() {
            "s3" => match maybe_auth {
                Some(SyncAuth::Aws(aws)) => match &aws.endpoint {
                    Some(endpoint) => Some(Url::parse(endpoint).map_err(|_| {
                        SyncEndpointRejection::new(format!(
                            "'{endpoint}' is not a valid S3 endpoint"
                        ))
                    })?),
                    None => None,
                },
                Some(SyncAuth::Bearer(_) | SyncAuth::Headers(_)) | None => None,
            },
            scheme
                if Self::HTTP_SCHEMES.contains(&scheme) || Self::S3_SCHEMES.contains(&scheme) =>
            {
                Some(url.clone())
            }
            _ => None,
        };
        match maybe_host_url {
            Some(host_url) => addresses
                .check_host(&host_url)
                .await
                .map_err(|e| SyncEndpointRejection::new(e.to_string())),
            None => Ok(()),
        }
    }

    /// An S3 URL names its bucket as the host; one of an S3-compatible store
    /// names the store, whose port only such a URL may give
    fn check_s3_url(url: &Url) -> Result<(), SyncEndpointRejection> {
        let has_host = url.host_str().is_some_and(|host| !host.is_empty());
        if !has_host || (url.scheme() == "s3" && url.port().is_some()) {
            return Err(SyncEndpointRejection::new(format!(
                "'{url}' is not a supported S3 URL: use 's3://<bucket>/<path>', or \
                 's3+http(s)://<host>[:<port>]/<bucket>/<path>' for an S3-compatible store"
            )));
        }
        Ok(())
    }

    /// The endpoint of an S3-compatible store: an HTTP(S) address and nothing
    /// more
    fn check_s3_endpoint(endpoint: &str) -> Result<(), SyncEndpointRejection> {
        let is_valid = Url::parse(endpoint).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some_and(|host| !host.is_empty())
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none()
        });
        if !is_valid {
            return Err(SyncEndpointRejection::new(format!(
                "'{endpoint}' is not a valid S3 endpoint: use 'http(s)://<host>[:<port>]'"
            )));
        }
        Ok(())
    }

    fn check_auth(
        auth: &odf::metadata::tasks::SyncAuth,
        scheme: &str,
        is_http: bool,
        is_s3: bool,
    ) -> Result<(), SyncEndpointRejection> {
        use odf::metadata::tasks::SyncAuth;

        let fits = match auth {
            SyncAuth::Bearer(_) | SyncAuth::Headers(_) => is_http,
            SyncAuth::Aws(_) => is_s3,
        };
        if !fits {
            let kind: &str = auth.into();
            return Err(SyncEndpointRejection::new(format!(
                "credentials of kind '{kind}' cannot be used with a '{scheme}' URL"
            )));
        }

        match auth {
            SyncAuth::Aws(aws) => {
                if aws.access_key.is_some() != aws.secret_key.is_some() {
                    return Err(SyncEndpointRejection::new(
                        "'accessKey' and 'secretKey' must be given together",
                    ));
                }
                if let Some(endpoint) = &aws.endpoint {
                    if scheme != "s3" {
                        return Err(SyncEndpointRejection::new(format!(
                            "a '{scheme}' URL names the endpoint already"
                        )));
                    }
                    Self::check_s3_endpoint(endpoint)?;
                }
            }
            SyncAuth::Headers(headers) => {
                if let Some(header) = headers
                    .headers
                    .iter()
                    .find(|header| http::HeaderName::try_from(header.name.as_str()).is_err())
                {
                    return Err(SyncEndpointRejection::new(format!(
                        "'{}' is not a valid name of an HTTP header",
                        header.name
                    )));
                }
            }
            SyncAuth::Bearer(_) => {}
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the endpoint of a sync may reach, by who stands behind the sync
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncEndpointRights {
    /// The addresses that reach what only the node may use, such as its disk
    pub may_use_node: bool,
    /// Any network address; otherwise only those of
    /// [`SyncAddressConfig`](crate::SyncAddressConfig)
    pub any_address: bool,
}

impl SyncEndpointRights {
    /// Of an administrator
    pub const ALL: Self = Self {
        may_use_node: true,
        any_address: true,
    };

    /// Of a sync no administrator stands behind
    pub const NONE: Self = Self {
        may_use_node: false,
        any_address: false,
    };

    /// Of a push flow: never what only the node may use, and any network
    /// address only when an administrator started the flow
    pub fn of_push_flow(started_by_administrator: bool) -> Self {
        Self {
            any_address: started_by_administrator,
            ..Self::NONE
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Whether the remote dataset is the source of a pull or the destination of a
/// push
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncDirection {
    Pull,
    Push,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
#[error("{reason}")]
pub struct SyncEndpointRejection {
    pub(crate) reason: String,
}

impl SyncEndpointRejection {
    fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::{assert_eq, assert_matches};

    use super::*;

    fn value() -> odf::metadata::config::ValueHandle {
        odf::metadata::config::ValueHandle {
            account: odf::ResourceOwnerHandle::new_test("alice"),
            r#type: odf::metadata::resources::TypeUri::new_unchecked(
                "https://opendatafabric.org/schemas/config/v1alpha1/SecretSet",
            ),
            id: odf::metadata::resources::ResourceID::new(uuid::Uuid::from_u128(1)),
            name: odf::metadata::resources::ResourceName::new_unchecked("remotes"),
            path: Some("TOKEN".to_string()),
        }
    }

    fn bearer() -> odf::metadata::tasks::SyncAuth {
        odf::metadata::tasks::SyncAuth::Bearer(odf::metadata::tasks::SyncAuthBearer {
            token: value(),
        })
    }

    fn aws(keys: (bool, bool), endpoint: bool) -> odf::metadata::tasks::SyncAuth {
        odf::metadata::tasks::SyncAuth::Aws(odf::metadata::tasks::SyncAuthAws {
            endpoint: endpoint.then(|| "https://minio.example.com".to_string()),
            region: None,
            access_key: keys.0.then(value),
            secret_key: keys.1.then(value),
        })
    }

    fn headers(name: &str) -> odf::metadata::tasks::SyncAuth {
        odf::metadata::tasks::SyncAuth::Headers(odf::metadata::tasks::SyncAuthHeaders {
            headers: vec![odf::metadata::tasks::SyncAuthHeader {
                name: name.to_string(),
                value: value(),
            }],
        })
    }

    fn reason(
        url: &str,
        auth: Option<&odf::metadata::tasks::SyncAuth>,
        may_use_node_addresses: bool,
    ) -> Option<String> {
        reason_in(SyncDirection::Pull, url, auth, may_use_node_addresses)
    }

    fn reason_in(
        direction: SyncDirection,
        url: &str,
        auth: Option<&odf::metadata::tasks::SyncAuth>,
        may_use_node_addresses: bool,
    ) -> Option<String> {
        SyncEndpointRules::check(url, auth, may_use_node_addresses, direction)
            .err()
            .map(|e| e.reason)
    }

    async fn host_reason(
        url: &str,
        auth: Option<&odf::metadata::tasks::SyncAuth>,
        addresses: odf::dataset::RemoteAddresses,
    ) -> Option<String> {
        SyncEndpointRules::check_hosts(&Url::parse(url).unwrap(), auth, addresses)
            .await
            .err()
            .map(|e| e.reason)
    }

    fn s3_endpoint(endpoint: &str) -> odf::metadata::tasks::SyncAuth {
        odf::metadata::tasks::SyncAuth::Aws(odf::metadata::tasks::SyncAuthAws {
            endpoint: Some(endpoint.to_string()),
            region: None,
            access_key: None,
            secret_key: None,
        })
    }

    #[tokio::test]
    async fn test_restricted_endpoints_reach_public_addresses_only() {
        use odf::dataset::RemoteAddresses::{Any, Public};

        for (url, auth) in [
            ("http://127.0.0.1:8080/foo/", None),
            ("odf+https://10.0.0.5/foo", None),
            ("http://169.254.169.254/latest/", None),
            ("odf+http://[::ffff:192.168.1.1]/foo", None),
            ("odf+http://[fe80::1]/foo", None),
            ("s3+http://172.16.0.1:9000/bucket/foo/", None),
            (
                "s3://bucket/foo/",
                Some(s3_endpoint("http://192.168.1.10:9000")),
            ),
        ] {
            assert_matches!(
                host_reason(url, auth.as_ref(), Public).await,
                Some(r) if r.contains("is not a public address"),
                "{url}"
            );
            assert_eq!(host_reason(url, auth.as_ref(), Any).await, None, "{url}");
        }
        for (url, auth) in [
            ("odf+https://8.8.8.8/foo", None),
            ("s3://bucket/foo/", None),
            ("s3://bucket/foo/", Some(s3_endpoint("https://1.1.1.1"))),
        ] {
            assert_eq!(host_reason(url, auth.as_ref(), Public).await, None, "{url}");
        }
    }

    #[tokio::test]
    async fn test_loopback_only_endpoints() {
        use odf::dataset::RemoteAddresses::Loopback;

        assert_eq!(
            host_reason("odf+http://127.0.0.1:8080/foo", None, Loopback).await,
            None
        );
        assert_eq!(
            host_reason("odf+http://[::1]:8080/foo", None, Loopback).await,
            None
        );
        assert_matches!(
            host_reason("odf+https://8.8.8.8/foo", None, Loopback).await,
            Some(r) if r.contains("is not a loopback address")
        );
    }

    #[test]
    fn test_endpoints_anyone_may_use() {
        for (url, auth) in [
            ("odf+https://node.example.com/acme/foo", Some(bearer())),
            ("odf+http://node.example.com/acme/foo", None),
            ("https://files.example.com/foo/", Some(headers("X-Api-Key"))),
            ("s3://bucket/foo/", Some(aws((true, true), true))),
            (
                "s3+https://minio.example.com/bucket/foo/",
                Some(aws((false, false), false)),
            ),
        ] {
            assert_eq!(reason(url, auth.as_ref(), false), None, "{url}");
        }
    }

    #[test]
    fn test_addresses_of_this_node_need_the_right_to_reach_them() {
        for url in ["file:///var/lib/kamu/foo/", "ipfs://bafy/", "ipns://k51/"] {
            assert_matches!(reason(url, None, false), Some(r) if r.contains("URL may reach what only the node may use"));
            assert_eq!(reason(url, None, true), None, "{url}");
        }
    }

    #[test]
    fn test_no_task_pushes_to_ipfs() {
        for url in ["ipfs://bafy/", "ipns://k51/"] {
            assert_matches!(
                reason_in(SyncDirection::Push, url, None, true),
                Some(r) if r.starts_with("a task cannot push"),
                "{url}"
            );
        }
        assert_eq!(
            reason_in(SyncDirection::Push, "file:///foo/", None, true),
            None
        );
    }

    #[test]
    fn test_no_task_pushes_to_read_only_http_storage() {
        for scheme in ["http", "https"] {
            assert_eq!(
                reason_in(
                    SyncDirection::Push,
                    &format!("{scheme}://example.com/foo/"),
                    None,
                    true
                ),
                Some(format!(
                    "a '{scheme}' URL is read-only; push to 'odf+{scheme}' instead"
                )),
            );
        }
        assert_eq!(
            reason_in(
                SyncDirection::Push,
                "odf+https://example.com/foo/",
                None,
                false
            ),
            None
        );
        assert_matches!(
            reason_in(SyncDirection::Push, "file:///foo/", None, false),
            Some(r) if r.ends_with("this sync may use 'odf+http', 'odf+https', 's3', 's3+http', 's3+https'")
        );
    }

    #[test]
    fn test_s3_endpoints_are_http_addresses_only() {
        let with_endpoint = |endpoint: &str| {
            odf::metadata::tasks::SyncAuth::Aws(odf::metadata::tasks::SyncAuthAws {
                endpoint: Some(endpoint.to_string()),
                region: None,
                access_key: None,
                secret_key: None,
            })
        };
        for endpoint in [
            "not a url",
            "ftp://minio.example.com",
            "https://minio.example.com/path",
            "https://user@minio.example.com",
            "https://minio.example.com?x=1",
        ] {
            assert_matches!(
                reason("s3://bucket/foo/", Some(&with_endpoint(endpoint)), false),
                Some(r) if r.contains("is not a valid S3 endpoint"),
                "{endpoint}"
            );
        }
        for endpoint in ["https://minio.example.com", "http://minio:9000/"] {
            assert_eq!(
                reason("s3://bucket/foo/", Some(&with_endpoint(endpoint)), false),
                None,
                "{endpoint}"
            );
        }
    }

    #[test]
    fn test_endpoints_refused_whoever_applies_them() {
        for (url, auth, expected) in [
            ("not a url", None, "is not a valid URL"),
            ("https://user:pass@example.com/foo/", None, "must not hold"),
            ("https://example.com/foo/?token=x", None, "must not hold"),
            ("https://example.com/foo/#x", None, "must not hold"),
            (
                "s3://bucket/foo/",
                Some(bearer()),
                "kind 'Bearer' cannot be used",
            ),
            (
                "https://example.com/foo/",
                Some(aws((true, true), false)),
                "kind 'Aws' cannot be used",
            ),
            ("file:///foo/", Some(bearer()), "cannot be used"),
            (
                "s3://bucket/foo/",
                Some(aws((true, false), false)),
                "must be given together",
            ),
            (
                "s3+http://minio:9000/bucket/",
                Some(aws((false, false), true)),
                "a 's3+http' URL names the endpoint already",
            ),
            (
                "https://example.com/foo/",
                Some(headers("bad header")),
                "not a valid name",
            ),
            ("s3://bucket:9000/foo/", None, "is not a supported S3 URL"),
            ("s3:///foo/", None, "is not a supported S3 URL"),
            ("s3+https:///bucket/foo/", None, "is not a supported S3 URL"),
        ] {
            assert_matches!(
                reason(url, auth.as_ref(), true),
                Some(r) if r.contains(expected),
                "{url}"
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
