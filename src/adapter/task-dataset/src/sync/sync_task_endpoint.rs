// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common::transaction;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_accounts_services::utils::AccountAuthorizationHelper;
use kamu_configuration::{ConfigValueNotFoundError, ConfigValueResolver, GetConfigValueError};
use kamu_resources::{CreationProvenance, DeclarativeResourceState};
use kamu_task_system::{
    SyncAddressConfig,
    SyncDirection,
    SyncEndpointRejection,
    SyncEndpointRights,
    SyncEndpointRules,
};
use kamu_task_system_services::TaskExecution;
use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;
use url::Url;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The remote dataset of a sync task, with the credentials the task may use
/// for it, as the task's identity sees them when it runs
pub(crate) struct SyncTaskEndpoint {
    pub(crate) remote_ref: odf::DatasetRefRemote,
    pub(crate) access: odf::dataset::RemoteAccess,
}

impl SyncTaskEndpoint {
    /// Checks the endpoint again, as the identity may have lost the
    /// administrator role since the task was applied. Only a pull that the
    /// node created, or a task that runs as an administrator, may use the
    /// node's own credentials; any other one without `auth` uses none. A push
    /// that the node created for a flow never does, whoever started the flow,
    /// and reaches any network address only when it runs as an administrator
    pub(crate) async fn resolve(
        execution: &TaskExecution,
        endpoint: &odf::metadata::tasks::SyncEndpoint,
        direction: SyncDirection,
    ) -> Result<Self, SyncTaskEndpointError> {
        let principal = execution.catalog().get_one::<Principal>().int_err()?;
        let address_config = execution
            .catalog()
            .get_one::<SyncAddressConfig>()
            .int_err()?;
        let rights = transaction!(
            #[catalog(execution.catalog())]
            |account_authorization_helper: Arc<dyn AccountAuthorizationHelper>|
             -> Result<_, InternalError> {
                Self::rights(
                    execution,
                    account_authorization_helper.as_ref(),
                    &principal,
                    direction,
                )
                .await
            }
        )?;
        // Resolving the host may take long, so no transaction is held
        let url = Self::checked_url(endpoint, direction, rights, &address_config).await?;
        let access = transaction!(
            #[catalog(execution.catalog())]
            |config_value_resolver: Arc<dyn ConfigValueResolver>|
             -> Result<_, SyncTaskEndpointError> {
                Self::access(endpoint, rights, &principal, config_value_resolver.as_ref()).await
            }
        )?;
        Ok(Self::new(url, access, rights, &address_config))
    }

    /// For a push that a flow of the legacy task system runs as the node, for
    /// whoever started the flow. That caller was checked when the flow
    /// started, so the push uses only the credentials it names, read as the
    /// node, and reaches any network address only if an administrator started
    /// it
    pub(crate) async fn resolve_for_legacy_flow(
        catalog: &dill::Catalog,
        endpoint: &odf::metadata::tasks::SyncEndpoint,
        started_by_administrator: bool,
    ) -> Result<Self, SyncTaskEndpointError> {
        let address_config = catalog.get_one::<SyncAddressConfig>().int_err()?;
        let rights = SyncEndpointRights::of_push_flow(started_by_administrator);
        let url = Self::checked_url(endpoint, SyncDirection::Push, rights, &address_config).await?;
        let access = transaction!(
            #[catalog(catalog)]
            |config_value_resolver: Arc<dyn ConfigValueResolver>|
             -> Result<_, SyncTaskEndpointError> {
                Self::access(
                    endpoint,
                    rights,
                    &Principal::Node,
                    config_value_resolver.as_ref(),
                )
                .await
            }
        )?;
        Ok(Self::new(url, access, rights, &address_config))
    }

    fn new(
        url: Url,
        access: odf::dataset::RemoteAccess,
        rights: SyncEndpointRights,
        address_config: &SyncAddressConfig,
    ) -> Self {
        Self {
            remote_ref: odf::DatasetRefRemote::Url(Arc::new(url)),
            access: access.within(address_config.addresses(rights)),
        }
    }

    async fn checked_url(
        endpoint: &odf::metadata::tasks::SyncEndpoint,
        direction: SyncDirection,
        rights: SyncEndpointRights,
        address_config: &SyncAddressConfig,
    ) -> Result<Url, SyncTaskEndpointError> {
        let url = SyncEndpointRules::check(
            &endpoint.url,
            endpoint.auth.as_ref(),
            rights.may_use_node,
            direction,
        )?;
        SyncEndpointRules::check_hosts(
            &url,
            endpoint.auth.as_ref(),
            address_config.addresses(rights),
        )
        .await?;
        Ok(url)
    }

    async fn access(
        endpoint: &odf::metadata::tasks::SyncEndpoint,
        rights: SyncEndpointRights,
        principal: &Principal,
        config_value_resolver: &dyn ConfigValueResolver,
    ) -> Result<odf::dataset::RemoteAccess, SyncTaskEndpointError> {
        match &endpoint.auth {
            Some(auth) => Self::named_access(config_value_resolver, principal, auth).await,
            None if rights.may_use_node => Ok(odf::dataset::RemoteAccess::node()),
            None => Ok(odf::dataset::RemoteAccess::anonymous()),
        }
    }

    async fn rights(
        execution: &TaskExecution,
        account_authorization_helper: &dyn AccountAuthorizationHelper,
        principal: &Principal,
        direction: SyncDirection,
    ) -> Result<SyncEndpointRights, InternalError> {
        let provenance =
            CreationProvenance::from_conditions(&execution.state().status().conditions)?;
        let is_internal = provenance.is_some_and(|provenance| provenance.is_internal());
        if is_internal && direction == SyncDirection::Pull {
            return Ok(SyncEndpointRights::ALL);
        }
        let is_admin = account_authorization_helper.is_admin(principal).await?;
        Ok(SyncEndpointRights {
            may_use_node: is_admin && !is_internal,
            any_address: is_admin,
        })
    }

    /// The credentials `auth` names, each value read as `principal`
    async fn named_access(
        config_value_resolver: &dyn ConfigValueResolver,
        principal: &Principal,
        auth: &odf::metadata::tasks::SyncAuth,
    ) -> Result<odf::dataset::RemoteAccess, SyncTaskEndpointError> {
        use odf::metadata::tasks::SyncAuth;

        let principal = principal.handle().int_err()?;
        let value = async |value_handle| -> Result<SecretString, SyncTaskEndpointError> {
            Ok(config_value_resolver
                .get_value(&principal, value_handle)
                .await?)
        };

        let access = match auth {
            SyncAuth::Bearer(bearer) => {
                odf::dataset::RemoteAccess::bearer(value(&bearer.token).await?.expose_secret())
                    .map_err(|_| SyncTaskEndpointError::InvalidCredential)?
            }
            SyncAuth::Headers(auth) => {
                let mut headers = Vec::with_capacity(auth.headers.len());
                for header in &auth.headers {
                    let name = http::HeaderName::try_from(header.name.as_str()).int_err()?;
                    let value = value(&header.value).await?;
                    headers.push((name, value.expose_secret().to_string()));
                }
                odf::dataset::RemoteAccess::http_headers(headers)
                    .map_err(|_| SyncTaskEndpointError::InvalidCredential)?
            }
            SyncAuth::Aws(aws) => {
                let keys = match (&aws.access_key, &aws.secret_key) {
                    (Some(access_key), Some(secret_key)) => Some(odf::dataset::S3AccessKeys {
                        access_key: value(access_key).await?,
                        secret_key: value(secret_key).await?,
                    }),
                    (None, None) => None,
                    (Some(_), None) | (None, Some(_)) => {
                        return Err(
                            InternalError::new("An AWS key is given without its pair").into()
                        );
                    }
                };
                odf::dataset::RemoteAccess::s3(odf::dataset::S3Access {
                    endpoint: aws.endpoint.clone(),
                    region: aws.region.clone(),
                    keys,
                })
            }
        };
        Ok(access)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub(crate) enum SyncTaskEndpointError {
    /// The identity may not use the endpoint
    #[error(transparent)]
    Rejected(#[from] SyncEndpointRejection),

    /// A set the credentials name is gone, lacks the value, or the identity
    /// may not use it any more
    #[error(transparent)]
    CredentialNotFound(ConfigValueNotFoundError),

    /// The value of a credential cannot be sent in an HTTP header
    #[error("A credential is not a valid value of an HTTP header")]
    InvalidCredential,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl From<GetConfigValueError> for SyncTaskEndpointError {
    fn from(e: GetConfigValueError) -> Self {
        match e {
            GetConfigValueError::NotFound(e) => Self::CredentialNotFound(e),
            GetConfigValueError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
