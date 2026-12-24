// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use odf_storage::RemoteAddressRefusedError;
use url::Url;

use crate::{Dataset, RemoteAccess};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait DatasetFactory: Send + Sync {
    /// Opens the dataset with the access of this node
    async fn get_dataset(
        &self,
        url: &Url,
        create_if_not_exists: bool,
    ) -> Result<Arc<dyn Dataset>, BuildDatasetError> {
        self.get_dataset_with_access(url, &RemoteAccess::node(), create_if_not_exists)
            .await
    }

    /// Opens the dataset with `access` alone: what only this node can reach,
    /// such as its disk, is refused unless that is [`RemoteAccess::node`], and
    /// so is a host outside the addresses of `access`
    async fn get_dataset_with_access(
        &self,
        url: &Url,
        access: &RemoteAccess,
        create_if_not_exists: bool,
    ) -> Result<Arc<dyn Dataset>, BuildDatasetError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum BuildDatasetError {
    #[error(transparent)]
    UnsupportedProtocol(#[from] UnsupportedProtocolError),
    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub struct UnsupportedProtocolError {
    pub message: Option<String>,
    pub url: Url,
}

impl UnsupportedProtocolError {
    /// The sync may not reach the address of `url`
    pub fn refused_address(url: &Url, error: &RemoteAddressRefusedError) -> Self {
        Self {
            message: Some(error.to_string()),
            url: url.clone(),
        }
    }
}

impl std::fmt::Display for UnsupportedProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(msg) = &self.message {
            write!(f, "{msg}")
        } else {
            write!(
                f,
                "Unsupported protocol {} when accessing dataset at {}",
                self.url.scheme(),
                self.url
            )
        }
    }
}
