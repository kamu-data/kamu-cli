// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use http::header::{AUTHORIZATION, InvalidHeaderValue};
use http::{HeaderMap, HeaderValue};
use internal_error::ResultIntoInternal;
use secrecy::SecretString;
use url::Url;

use crate::{BuildDatasetError, OdfServerAccessTokenResolver, UnsupportedProtocolError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The credentials a dataset behind a URL is opened with. Its `Debug` output
/// shows no secrets
#[derive(Debug, Clone)]
pub enum RemoteAccess {
    /// Whatever this node has access to: its stored access tokens, its cloud
    /// credentials, its disk and its IPFS gateway
    Node,

    /// No credentials at all
    Anonymous,

    /// Headers of every HTTP request, their values marked as sensitive
    HttpHeaders(HeaderMap),

    S3(S3Access),
}

impl RemoteAccess {
    pub fn bearer(token: &str) -> Result<Self, InvalidHeaderValue> {
        Ok(Self::HttpHeaders(Self::bearer_headers(token)?))
    }

    /// The `Authorization` header carrying `token`, its value marked as
    /// sensitive
    pub fn bearer_headers(token: &str) -> Result<HeaderMap, InvalidHeaderValue> {
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, sensitive(&format!("Bearer {token}"))?);
        Ok(headers)
    }

    /// Whether these are the node's own credentials, which alone reach its disk
    /// and its IPFS gateway
    pub fn is_node(&self) -> bool {
        match self {
            Self::Node => true,
            Self::Anonymous | Self::HttpHeaders(_) | Self::S3(_) => false,
        }
    }

    pub fn http_headers(
        headers: impl IntoIterator<Item = (http::HeaderName, String)>,
    ) -> Result<Self, InvalidHeaderValue> {
        let headers = headers
            .into_iter()
            .map(|(name, value)| Ok((name, sensitive(&value)?)))
            .collect::<Result<_, InvalidHeaderValue>>()?;
        Ok(Self::HttpHeaders(headers))
    }

    /// What to send with an HTTP request to the dataset at `http_url`
    pub fn headers_for(
        &self,
        http_url: &Url,
        node_tokens: &dyn OdfServerAccessTokenResolver,
    ) -> Result<HeaderMap, BuildDatasetError> {
        match self {
            Self::Node => match node_tokens.resolve_odf_dataset_access_token(http_url) {
                Some(token) => Ok(Self::bearer_headers(&token).int_err()?),
                None => Ok(HeaderMap::new()),
            },
            Self::Anonymous => Ok(HeaderMap::new()),
            Self::HttpHeaders(headers) => Ok(headers.clone()),
            Self::S3(_) => Err(Self::unsupported(http_url).into()),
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

fn sensitive(value: &str) -> Result<HeaderValue, InvalidHeaderValue> {
    let mut value = HeaderValue::from_str(value)?;
    value.set_sensitive(true);
    Ok(value)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
