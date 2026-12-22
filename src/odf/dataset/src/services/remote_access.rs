// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use http::header::{AUTHORIZATION, InvalidHeaderValue};
use http::{HeaderMap, HeaderName, HeaderValue};
use internal_error::ResultIntoInternal;
use secrecy::SecretString;
use url::Url;

use crate::{
    BuildDatasetError,
    OdfServerAccessTokenResolver,
    RemoteAddresses,
    UnsupportedProtocolError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The credentials a dataset behind a URL is opened with, and the addresses it
/// may be reached at. Its `Debug` output shows no secrets
#[derive(Debug, Clone)]
pub struct RemoteAccess {
    pub credentials: RemoteCredentials,
    pub addresses: RemoteAddresses,
}

impl RemoteAccess {
    /// The node's own credentials, at any address
    pub fn node() -> Self {
        RemoteCredentials::Node.into()
    }

    pub fn anonymous() -> Self {
        RemoteCredentials::Anonymous.into()
    }

    pub fn bearer(token: &str) -> Result<Self, InvalidHeaderValue> {
        Ok(RemoteCredentials::HttpHeaders(Self::bearer_headers(token)?).into())
    }

    pub fn http_headers(
        headers: impl IntoIterator<Item = (HeaderName, String)>,
    ) -> Result<Self, InvalidHeaderValue> {
        let headers = headers
            .into_iter()
            .map(|(name, value)| Ok((name, Self::sensitive(&value)?)))
            .collect::<Result<_, InvalidHeaderValue>>()?;
        Ok(RemoteCredentials::HttpHeaders(headers).into())
    }

    pub fn s3(access: S3Access) -> Self {
        RemoteCredentials::S3(access).into()
    }

    /// The same credentials, reaching only `addresses`
    pub fn within(self, addresses: RemoteAddresses) -> Self {
        Self {
            credentials: self.credentials,
            addresses,
        }
    }

    /// The `Authorization` header carrying `token`, its value marked as
    /// sensitive
    pub fn bearer_headers(token: &str) -> Result<HeaderMap, InvalidHeaderValue> {
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, Self::sensitive(&format!("Bearer {token}"))?);
        Ok(headers)
    }

    /// Whether these are the node's own credentials, which alone reach its disk
    /// and its IPFS gateway
    pub fn is_node(&self) -> bool {
        match self.credentials {
            RemoteCredentials::Node => true,
            RemoteCredentials::Anonymous
            | RemoteCredentials::HttpHeaders(_)
            | RemoteCredentials::S3(_) => false,
        }
    }

    /// What to send with an HTTP request to the dataset at `http_url`
    pub fn headers_for(
        &self,
        http_url: &Url,
        node_tokens: &dyn OdfServerAccessTokenResolver,
    ) -> Result<HeaderMap, BuildDatasetError> {
        match &self.credentials {
            RemoteCredentials::Node => match node_tokens.resolve_odf_dataset_access_token(http_url)
            {
                Some(token) => Ok(Self::bearer_headers(&token).int_err()?),
                None => Ok(HeaderMap::new()),
            },
            RemoteCredentials::Anonymous => Ok(HeaderMap::new()),
            RemoteCredentials::HttpHeaders(headers) => Ok(headers.clone()),
            RemoteCredentials::S3(_) => Err(Self::unsupported(http_url).into()),
        }
    }

    /// These credentials cannot be used at `url`
    pub fn unsupported(url: &Url) -> UnsupportedProtocolError {
        UnsupportedProtocolError {
            message: Some(format!(
                "The given credentials cannot be used with protocol {}",
                url.scheme()
            )),
            url: url.clone(),
        }
    }

    fn sensitive(value: &str) -> Result<HeaderValue, InvalidHeaderValue> {
        let mut value = HeaderValue::from_str(value)?;
        value.set_sensitive(true);
        Ok(value)
    }
}

impl From<RemoteCredentials> for RemoteAccess {
    fn from(credentials: RemoteCredentials) -> Self {
        Self {
            credentials,
            addresses: RemoteAddresses::Any,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub enum RemoteCredentials {
    /// Whatever this node has access to: its stored access tokens, its cloud
    /// credentials, its disk and its IPFS gateway
    Node,

    /// No credentials at all
    Anonymous,

    /// Headers of every HTTP request, their values marked as sensitive
    HttpHeaders(HeaderMap),

    S3(S3Access),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct S3Access {
    /// Of an S3-compatible store that the URL does not name
    pub endpoint: Option<String>,
    pub region: Option<String>,
    /// `None` for unsigned requests
    pub keys: Option<S3AccessKeys>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct S3AccessKeys {
    pub access_key: SecretString,
    pub secret_key: SecretString,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
