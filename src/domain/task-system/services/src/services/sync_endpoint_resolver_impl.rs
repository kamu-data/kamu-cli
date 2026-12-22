// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu_configuration::ConfigValueResolver;
use kamu_task_system::{
    ResolveSyncEndpointError,
    SyncDirection,
    SyncEndpointResolver,
    SyncEndpointRules,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct SyncEndpointResolverImpl {
    config_value_resolver: Arc<dyn ConfigValueResolver>,
}

#[dill::component(pub)]
#[dill::interface(dyn SyncEndpointResolver)]
impl SyncEndpointResolverImpl {
    pub fn new(config_value_resolver: Arc<dyn ConfigValueResolver>) -> Self {
        Self {
            config_value_resolver,
        }
    }

    /// The credentials of a sync endpoint, with each value reference resolved
    /// to a handle
    async fn resolve_auth(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        auth: odf::metadata::tasks::SyncAuthInput,
        account_id: &odf::AccountID,
    ) -> Result<odf::metadata::tasks::SyncAuth, ResolveSyncEndpointError> {
        use odf::metadata::tasks::{SyncAuth, SyncAuthInput};

        let resolve = |value_ref: odf::metadata::config::ValueRef| async move {
            self.config_value_resolver
                .resolve_value_handle(principal, &value_ref, account_id)
                .await
        };
        Ok(match auth {
            SyncAuthInput::Bearer(auth) => SyncAuth::Bearer(odf::metadata::tasks::SyncAuthBearer {
                token: resolve(auth.token).await?,
            }),
            SyncAuthInput::Aws(auth) => {
                let access_key = match auth.access_key {
                    Some(key) => Some(resolve(key).await?),
                    None => None,
                };
                let secret_key = match auth.secret_key {
                    Some(key) => Some(resolve(key).await?),
                    None => None,
                };
                SyncAuth::Aws(odf::metadata::tasks::SyncAuthAws {
                    endpoint: auth.endpoint,
                    region: auth.region,
                    access_key,
                    secret_key,
                })
            }
            SyncAuthInput::Headers(auth) => {
                let mut headers = Vec::with_capacity(auth.headers.len());
                for header in auth.headers {
                    headers.push(odf::metadata::tasks::SyncAuthHeader {
                        name: header.name,
                        value: resolve(header.value).await?,
                    });
                }
                SyncAuth::Headers(odf::metadata::tasks::SyncAuthHeaders { headers })
            }
        })
    }
}

#[async_trait::async_trait]
impl SyncEndpointResolver for SyncEndpointResolverImpl {
    async fn resolve(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        endpoint: odf::metadata::tasks::SyncEndpointInput,
        account_id: &odf::AccountID,
        may_use_node: bool,
        direction: SyncDirection,
    ) -> Result<odf::metadata::tasks::SyncEndpoint, ResolveSyncEndpointError> {
        let maybe_auth = match endpoint.auth {
            Some(auth) => Some(self.resolve_auth(principal, auth, account_id).await?),
            None => None,
        };
        SyncEndpointRules::check(&endpoint.url, maybe_auth.as_ref(), may_use_node, direction)?;
        Ok(odf::metadata::tasks::SyncEndpoint {
            url: endpoint.url,
            auth: maybe_auth,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
