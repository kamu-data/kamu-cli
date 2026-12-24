// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_configuration::{ConfigValueNotFoundError, InvalidValueRefError, ResolveValueHandleError};
use thiserror::Error;

use crate::{SyncDirection, SyncEndpointRejection, SyncEndpointRights};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Turns the endpoint of a sync, as someone names it, into the endpoint a task
/// stores: its credentials resolved to handles and the address rules checked.
/// Applying a task and starting a push flow both check an endpoint this way
#[async_trait::async_trait]
pub trait SyncEndpointResolver: Send + Sync {
    /// Resolves each credential value as `principal` sees it: a set named
    /// without an account is looked up in `account_id`, and a set the principal
    /// may not use is reported missing. `rights` say whether the endpoint may
    /// reach what only the node may use, and which network addresses
    async fn resolve(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        endpoint: odf::metadata::tasks::SyncEndpointInput,
        account_id: &odf::AccountID,
        rights: SyncEndpointRights,
        direction: SyncDirection,
    ) -> Result<odf::metadata::tasks::SyncEndpoint, ResolveSyncEndpointError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum ResolveSyncEndpointError {
    #[error(transparent)]
    InvalidCredentialRef(#[from] InvalidValueRefError),

    #[error(transparent)]
    CredentialNotFound(#[from] ConfigValueNotFoundError),

    #[error(transparent)]
    Rejected(#[from] SyncEndpointRejection),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl From<ResolveValueHandleError> for ResolveSyncEndpointError {
    fn from(e: ResolveValueHandleError) -> Self {
        match e {
            ResolveValueHandleError::InvalidRef(e) => Self::InvalidCredentialRef(e),
            ResolveValueHandleError::NotFound(e) => Self::CredentialNotFound(e),
            ResolveValueHandleError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
