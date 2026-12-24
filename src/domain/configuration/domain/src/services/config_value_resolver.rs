// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use secrecy::SecretString;
use thiserror::Error;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resolves references to values of `VariableSet`s and `SecretSet`s for a
/// principal. A set the principal may not use is reported as missing.
///
/// It reads the accepted spec, not the entries reconciled from it, so a value
/// can be used as soon as its set is applied.
#[async_trait::async_trait]
pub trait ConfigValueResolver: Send + Sync {
    /// Finds the set `value_ref` names. A set with an ID is found by that
    /// alone; one with a name in the account the reference gives, or else in
    /// `default_account_id`. Does not check that the set has the value
    async fn resolve_value_handle(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        value_ref: &odf::metadata::config::ValueRef,
        default_account_id: &odf::AccountID,
    ) -> Result<odf::metadata::config::ValueHandle, ResolveValueHandleError>;

    /// The current value, decrypted
    async fn get_value(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        value_handle: &odf::metadata::config::ValueHandle,
    ) -> Result<SecretString, GetConfigValueError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum ResolveValueHandleError {
    #[error(transparent)]
    InvalidRef(#[from] InvalidValueRefError),

    #[error(transparent)]
    NotFound(#[from] ConfigValueNotFoundError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum GetConfigValueError {
    #[error(transparent)]
    NotFound(#[from] ConfigValueNotFoundError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The reference cannot name a value whatever sets exist
#[derive(Debug, Error)]
#[error("Invalid value reference: {reason}")]
pub struct InvalidValueRefError {
    pub reason: &'static str,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
#[error("{description} not found")]
pub struct ConfigValueNotFoundError {
    pub description: String,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
